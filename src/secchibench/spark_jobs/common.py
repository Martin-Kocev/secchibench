"""Shared Spark job construction and instrumentation."""

from __future__ import annotations

import contextlib
import os
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from secchibench.adapters import AdapterContext, FormatAdapter, adapter_for
from secchibench.config import AppConfig, load_config
from secchibench.correctness import result_hash
from secchibench.lifecycle import (
    COLD_CACHE_HOST_PROCEDURE_ENV,
    HOST_PAGE_CACHE_LIMITATION,
)
from secchibench.resource_sampler import ResourceSampler, ResourceSummary, cadvisor_fetcher
from secchibench.spark_eventlog import SparkEventLogCursor, SparkExecutionMetrics
from secchibench.thermal import ThermalObservation, observe_thermal_throttling
from secchibench.tpch import TABLES


def project_root() -> Path:
    return Path(os.environ.get("SECCHIBENCH_PROJECT_ROOT", Path.cwd())).resolve()


def configuration() -> AppConfig:
    return load_config(root=project_root())


def spark_session(app_name: str, options: Mapping[str, str] | None = None) -> Any:
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError("pyspark is unavailable in the benchmark driver image") from exc
    builder = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    for name, value in (options or {}).items():
        builder = builder.config(name, value)
    return builder.getOrCreate()


def adapter(
    config: AppConfig,
    table_format: str,
    *,
    compression: str,
    partitioning: str,
    target_file_size_mb: int,
    table_mode: str,
) -> FormatAdapter:
    context = AdapterContext(
        warehouse_uri=config.storage.warehouse_uri(table_format),
        database=config.storage.database,
        catalog=config.storage.iceberg_catalog,
        compression=compression,
        partitioning=partitioning,
        target_file_size_mb=target_file_size_mb,
        table_mode=table_mode,
    )
    return adapter_for(table_format, context)


def register_tpch_views(
    spark: Any, format_adapter: FormatAdapter, *, read_mode: str = "snapshot"
) -> None:
    for table in TABLES:
        format_adapter.register_view(spark, table, read_mode=read_mode)


def _normalize_metric_name(name: Any) -> str:
    return str(name).lower().replace(" ", "").replace("_", "")


_SCAN_FILE_NAMES = frozenset({"numfiles", "numberoffiles", "resultdatafiles"})
_SCAN_PARTITION_NAMES = frozenset({"numpartitions", "numberofpartitions"})


def _as_metric_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value) if value >= 0 else None
    try:
        return int(str(value).strip())
    except (ValueError, TypeError):
        return None


def _scala_entries(scala_map: Any) -> list[tuple[Any, Any]]:
    """Read (key, SQLMetric) pairs from a Scala map via py4j.

    ``keySet().toArray()`` is not callable through py4j (Scala ``toArray``
    needs a ClassTag), so iteration goes through ``keysIterator()`` with a
    direct ``get()`` fallback for known candidate names.
    """
    entries: list[tuple[Any, Any]] = []
    try:
        iterator = scala_map.keysIterator()
        while bool(iterator.hasNext()):
            key = iterator.next()
            entries.append((key, scala_map.apply(key)))
        if entries:
            return entries
    except Exception:  # noqa: BLE001
        pass
    for candidate in (
        "numFiles",
        "numberOfFiles",
        "numPartitions",
        "numberOfPartitions",
        "filesSizeInBytes",
        "numOutputRows",
    ):
        try:
            option = scala_map.get(candidate)
            if option is not None and bool(option.isDefined()):
                entries.append((candidate, option.get()))
        except Exception:  # noqa: BLE001
            continue
    return entries


def _final_plan(executed_plan: Any) -> Any:
    """Unwrap AdaptiveSparkPlan to the executed final plan.

    Every TPC-H query runs adaptive, so the plan handed back after
    ``collect()`` is an ``AdaptiveSparkPlan`` whose own leaves carry no
    metrics. Its ``executedPlan()`` is the final physical plan with the real
    scan leaves. Safe only post-action (pre-execution it would trigger work);
    ``timed_collect`` calls this strictly after ``collect()``.
    """
    try:
        class_name = str(executed_plan.getClass().getName())
    except Exception:  # noqa: BLE001 — pure-python stubs have no JVM class
        return executed_plan
    if "AdaptiveSparkPlan" in class_name:
        try:
            return executed_plan.executedPlan()
        except Exception:  # noqa: BLE001
            return executed_plan
    return executed_plan


def _expand_leaf(leaf: Any, _depth: int = 0) -> list[Any]:
    """Expand query-stage placeholders into their materialized scan leaves.

    ``ShuffleQueryStageExec``/``BroadcastQueryStageExec`` report no children
    to ``collectLeaves`` but carry the executed stage plan in their ``plan``
    field. Recurse there (depth-capped); anything else is a true leaf.
    """
    if _depth > 10:
        return [leaf]
    try:
        class_name = str(leaf.getClass().getName())
    except Exception:  # noqa: BLE001 — pure-python stubs have no JVM class
        return [leaf]
    if "QueryStage" not in class_name:
        return [leaf]
    try:
        stage_plan = leaf.plan()
    except Exception:  # noqa: BLE001
        return [leaf]
    try:
        stage_leaves = stage_plan.collectLeaves()
    except Exception:  # noqa: BLE001
        return [leaf]
    items: list[Any] = []
    try:
        if isinstance(stage_leaves, (list, tuple)):
            items = list(stage_leaves)
        else:
            iterator = stage_leaves.iterator()
            while bool(iterator.hasNext()):
                items.append(iterator.next())
    except Exception:  # noqa: BLE001
        return [leaf]
    expanded: list[Any] = []
    for item in items or [stage_plan]:
        expanded.extend(_expand_leaf(item, _depth + 1))
    return expanded


def scan_leaf_metrics(executed_plan: Any) -> tuple[dict[str, int | None], dict[str, Any]]:
    """Aggregate file/partition counts from executed-plan scan leaves.

    The Spark 3.5 event log carries no per-task accumulables, so scan counts
    are read in-process from the executed plan's leaf SQL metrics right after
    the action completes — the same plan, the same operation, no listener.
    Each leaf is one scan, so counts sum across leaves. Unknown metric names
    are returned under ``observed`` for the record instead of being guessed.
    Pure duck typing: unit tests pass stub plans, production passes the JVM
    ``SparkPlan``. Never raises; unparseable leaves are skipped.
    """
    files = 0
    partitions = 0
    seen_files = False
    seen_partitions = False
    observed: dict[str, Any] = {}
    try:
        leaves = _final_plan(executed_plan).collectLeaves()
    except Exception:  # noqa: BLE001
        return {"files_scanned": None, "partitions_scanned": None}, observed
    items: list[Any] = []
    try:
        if isinstance(leaves, (list, tuple)):
            items = list(leaves)
        else:
            iterator = leaves.iterator()
            while bool(iterator.hasNext()):
                items.append(iterator.next())
            if not items:
                items = [leaves.apply(index) for index in range(int(leaves.length()))]
    except Exception as exc:  # noqa: BLE001
        try:
            items = list(leaves)
        except Exception:  # noqa: BLE001
            return {"files_scanned": None, "partitions_scanned": None}, {
                "_errors": [f"leaf traversal failed: {exc}"]
            }
    errors: list[str] = []
    raw_leaves: list[Any] = []
    for leaf in items:
        raw_leaves.extend(_expand_leaf(leaf))
    for leaf in raw_leaves:
        try:
            node_name = str(leaf.nodeName())
            raw_metrics = leaf.metrics()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"leaf read failed: {exc}")
            continue
        entries: list[tuple[Any, Any]] = []
        try:
            # NOTE: isinstance only — hasattr() is always truthy on py4j
            # proxies and would route JVM maps into a nonexistent items().
            if isinstance(raw_metrics, Mapping):
                entries = list(raw_metrics.items())
            else:
                entries = _scala_entries(raw_metrics)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"metric enumeration failed: {exc}")
            continue
        leaf_observed: dict[str, Any] = {}
        for raw_name, raw_metric in entries:
            try:
                value = raw_metric.value() if hasattr(raw_metric, "value") else raw_metric
            except Exception:  # noqa: BLE001
                continue
            number = _as_metric_int(value() if callable(value) else value)
            leaf_observed[str(raw_name)] = number
            if number is None:
                continue
            normalized = _normalize_metric_name(raw_name)
            if normalized in _SCAN_FILE_NAMES:
                files += number
                seen_files = True
            elif normalized in _SCAN_PARTITION_NAMES:
                partitions += number
                seen_partitions = True
        if leaf_observed:
            key = node_name
            suffix = 2
            while key in observed:
                key = f"{node_name}#{suffix}"
                suffix += 1
            observed[key] = leaf_observed
    if errors and not observed:
        observed["_errors"] = errors[:5]
    return (
        {
            "files_scanned": files if seen_files else None,
            "partitions_scanned": partitions if seen_partitions else None,
        },
        observed,
    )


def timed_collect(
    frame: Any,
) -> tuple[list[Any], float, float, str, dict[str, Any], dict[str, int | None]]:
    planning_start = time.perf_counter_ns()
    query_execution = frame._jdf.queryExecution()
    executed_plan = query_execution.executedPlan()
    plan_text = executed_plan.toString()
    planning_ms = (time.perf_counter_ns() - planning_start) / 1_000_000
    execution_start = time.perf_counter_ns()
    rows = frame.collect()
    execution_ms = (time.perf_counter_ns() - execution_start) / 1_000_000
    digest = result_hash(rows)
    # Scan-leaf metrics are read after the action, so values are final. The
    # plan is re-fetched because adaptive execution may replace it mid-query.
    # This runs after execution_ms is recorded and never perturbs timing.
    scan_counts: dict[str, int | None] = {"files_scanned": None, "partitions_scanned": None}
    scan_observed: dict[str, Any] = {}
    if instrumentation_disabled():
        scan_observed = {
            "_disabled": "SECCHIBENCH_DISABLE_INSTRUMENTATION=1; leaf walk skipped."
        }
    else:
        try:
            final_plan = frame._jdf.queryExecution().executedPlan()
            scan_counts, scan_observed = scan_leaf_metrics(final_plan)
        except Exception:  # noqa: BLE001 — scan counts stay null, never zero
            pass
    instrumentation = {
        "planning_method": "Spark QueryExecution.executedPlan materialization",
        "execution_method": "Spark action collect() after plan materialization",
        "plan": plan_text,
        "scan_leaf_metrics": {
            "method": "Executed-plan scan-leaf SQL metrics read after collect()",
            "observed": scan_observed,
            "limitation": (
                "Leaf numFiles/numPartitions sum across scans; connector metric "
                "names differ per format and are recorded verbatim under "
                "observed. Counts may include retried-task double counting."
            ),
        },
        "metric_limitations": (
            "Per-operation Spark execution metrics come from the event-log delta "
            "parsed after the timed region (see instrumentation:spark_event_log); "
            "null fields mean the log did not attribute them, never zero."
        ),
    }
    return rows, planning_ms, execution_ms, digest, instrumentation, scan_counts


def event_log_dir() -> Path:
    return Path(os.environ.get("SECCHIBENCH_EVENT_LOG_DIR", "/opt/spark/events"))


def new_event_cursor(spark: Any) -> SparkEventLogCursor:
    return SparkEventLogCursor(
        event_dir=event_log_dir(),
        application_id=str(spark.sparkContext.applicationId),
    )


def operation_sampler() -> ResourceSampler:
    interval = os.environ.get("SECCHIBENCH_RESOURCE_INTERVAL_S", "")
    try:
        interval_s = float(interval) if interval else 0.5
    except ValueError:
        interval_s = 0.5
    return ResourceSampler(fetcher=cadvisor_fetcher(), interval_s=interval_s)


def attach_operation_metrics(
    record: Any,
    *,
    spark_metrics: SparkExecutionMetrics | None = None,
    spark_note: dict[str, Any] | None = None,
    resource_summary: ResourceSummary | None = None,
    thermal_observation: ThermalObservation | None = None,
) -> None:
    """Fill the record's metric fields without ever inventing data.

    Every argument is optional; unobserved metrics stay ``None`` and the
    reason is recorded under ``record.instrumentation``. Values already set
    on the record (e.g. scan-leaf counts from ``timed_collect``) take
    precedence and are never overwritten with ``None``. Safe to call on
    failed records. Never raises.
    """
    try:
        if spark_metrics is not None:
            for field_name in (
                "bytes_scanned",
                "files_scanned",
                "partitions_scanned",
                "spark_task_count",
                "spark_stage_count",
                "executor_cpu_time_ms",
                "shuffle_read_bytes",
                "shuffle_write_bytes",
                "spill_bytes",
                "gc_time_ms",
                "failed_tasks",
                "task_retries",
            ):
                if getattr(record, field_name, None) is None:
                    setattr(record, field_name, getattr(spark_metrics, field_name, None))
        if resource_summary is not None:
            for field_name in (
                "avg_cpu_percent",
                "peak_cpu_percent",
                "avg_memory_bytes",
                "peak_memory_bytes",
                "disk_read_bytes",
                "disk_write_bytes",
                "network_receive_bytes",
                "network_transmit_bytes",
                "oom_events",
            ):
                if getattr(record, field_name, None) is None:
                    setattr(record, field_name, getattr(resource_summary, field_name, None))
        thermal = thermal_observation
        if thermal is None:
            try:
                thermal = observe_thermal_throttling()
            except Exception:  # noqa: BLE001 — instrumentation must not fail the run
                thermal = None
        if thermal is not None:
            record.thermal_throttling_observed = thermal.value
        instrumentation = dict(record.instrumentation or {})
        instrumentation["spark_event_log"] = dict(spark_note or {}) or {
            "limitation": "No Spark event-log window was attributed to this operation."
        }
        if resource_summary is not None:
            instrumentation["resources"] = dict(resource_summary.instrumentation)
        else:
            instrumentation["resources"] = {
                "limitation": (
                    "Container sampling runs around query, load, and mutation "
                    "operations only; this operation type carries no resource sample."
                )
            }
        if thermal is not None:
            instrumentation["thermal"] = {
                "method": thermal.method,
                "limitation": thermal.limitation,
                "detail": thermal.detail,
            }
        record.instrumentation = instrumentation
    except Exception:  # noqa: BLE001 — instrumentation must not fail the run
        pass


DISABLE_INSTRUMENTATION_ENV = "SECCHIBENCH_DISABLE_INSTRUMENTATION"


def instrumentation_disabled() -> bool:
    """Escape hatch for overhead A/B runs: skip sampler thread and cursor."""
    return os.environ.get(DISABLE_INSTRUMENTATION_ENV, "").strip().lower() in (
        "1",
        "true",
        "yes",
    )


class OperationMeasurement:
    """One operation's sampler + event-log window, used as a context manager.

    Two independent mechanisms with different spans:

    - The resource sampler is a background thread: it must SPAN the operation
      (started on entry, stopped on exit) to yield averages and peaks.
    - The event-log window must MATCH the `perf_counter` timing region
      exactly: open it with :meth:`open_event_window` at the same statement
      where timing starts, close it with :meth:`close_event_window` where
      timing ends. Anything else (view registration, source reads,
      post-write inventories) falls outside and is never attributed.

    When `SECCHIBENCH_DISABLE_INSTRUMENTATION=1`, the sampler and cursor are
    skipped while every other behaviour stays identical.
    """

    def __init__(
        self,
        spark: Any,
        cursor: SparkEventLogCursor | None,
        *,
        sample_resources: bool = True,
        expect_jobs: bool = True,
    ) -> None:
        self._cursor = cursor
        self._sample_resources = sample_resources
        self._expect_jobs = expect_jobs
        self._disabled = instrumentation_disabled()
        self._sampler: ResourceSampler | None = None
        self.spark_metrics: SparkExecutionMetrics | None = None
        self.spark_note: dict[str, Any] | None = None
        self.resource_summary: ResourceSummary | None = None
        self._sampler_stopped = False
        self._window_open = False
        self._window_closed = False
        try:
            self._application_id = str(spark.sparkContext.applicationId)
        except Exception:  # noqa: BLE001
            self._application_id = None

    def start(self) -> OperationMeasurement:
        """Start the resource sampler; safe to call once per operation."""
        if self._sample_resources and not self._disabled:
            try:
                self._sampler = operation_sampler()
                self._sampler.__enter__()
            except Exception:  # noqa: BLE001
                self._sampler = None
        return self

    def open_event_window(self) -> OperationMeasurement:
        """Snapshot log offsets: earlier jobs are excluded from this window."""
        if self._window_open or self._disabled:
            return self
        self._window_open = True
        if self._cursor is not None:
            with contextlib.suppress(Exception):
                self._cursor.mark()
        return self

    def close_event_window(self) -> OperationMeasurement:
        """Parse the delta since :meth:`open_event_window`; idempotent."""
        if self._window_closed:
            return self
        self._window_closed = True
        if self._disabled:
            self.spark_note = {
                "method": "Spark event-log delta parse after the timed region",
                "limitation": (
                    "Instrumentation disabled via "
                    "SECCHIBENCH_DISABLE_INSTRUMENTATION=1; Spark fields stay null."
                ),
            }
            return self
        if not self._window_open:
            self.spark_note = {
                "method": "Spark event-log delta parse after the timed region",
                "limitation": (
                    "The event window was never opened (the operation failed "
                    "before its timed region); nothing is attributed, never zero."
                ),
            }
            return self
        if self._cursor is not None:
            try:
                self.spark_metrics, self.spark_note = self._cursor.collect_delta(
                    expect_jobs=self._expect_jobs
                )
            except Exception:  # noqa: BLE001
                self.spark_metrics, self.spark_note = None, {
                    "limitation": "Event-log collection raised unexpectedly; metrics stay null."
                }
        elif self._application_id is not None:
            self.spark_note = {
                "limitation": "No event-log cursor was available for this session.",
                "application_id": self._application_id,
            }
        return self

    def stop(self) -> OperationMeasurement:
        """Stop sampling; closes an open event window as a backstop."""
        if not self._sampler_stopped:
            self._sampler_stopped = True
            if self._sampler is not None:
                try:
                    self._sampler.__exit__(None, None, None)
                    self.resource_summary = self._sampler.summary()
                except Exception:  # noqa: BLE001
                    self.resource_summary = None
            elif self._disabled:
                self.resource_summary = ResourceSummary(
                    instrumentation={
                        "limitation": (
                            "Instrumentation disabled via "
                            "SECCHIBENCH_DISABLE_INSTRUMENTATION=1; resource fields "
                            "stay null."
                        )
                    }
                )
        self.close_event_window()
        return self

    def __enter__(self) -> OperationMeasurement:
        return self.start()

    def __exit__(self, *args: Any) -> None:
        self.stop()

    def attach(self, record: Any) -> None:
        attach_operation_metrics(
            record,
            spark_metrics=self.spark_metrics,
            spark_note=self.spark_note,
            resource_summary=self.resource_summary,
        )


def spark_environment(spark: Any) -> dict[str, Any]:
    conf = dict(spark.sparkContext.getConf().getAll())
    return {
        "spark_version": spark.version,
        "java_version": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
        "scala_version": spark.sparkContext._jvm.scala.util.Properties.versionNumberString(),
        "spark_application_id": spark.sparkContext.applicationId,
        "spark_master": spark.sparkContext.master,
        "spark_config": conf,
        "iceberg_version": os.environ.get("ICEBERG_VERSION"),
        "delta_version": os.environ.get("DELTA_VERSION"),
        "hudi_version": os.environ.get("HUDI_VERSION"),
        "hadoop_aws_version": os.environ.get("HADOOP_AWS_VERSION"),
        "minio_version": os.environ.get("MINIO_VERSION"),
        "catalog_version": os.environ.get("ICEBERG_REST_VERSION"),
        "tpch_generator_version": os.environ.get("TPCH_DBGEN_VERSION"),
    }


def clear_spark_cache(spark: Any, cache_state: str) -> tuple[str, bool]:
    if cache_state == "warm":
        return "No cache clearing; prior Spark/OS/MinIO cache state retained", True
    if cache_state != "cold":
        raise ValueError("cache_state must be warm or cold")
    spark.catalog.clearCache()
    host_procedure = os.environ.get(COLD_CACHE_HOST_PROCEDURE_ENV, "").strip()
    if host_procedure:
        host_part = (
            "Host cold reset ran before this driver session, outside the timed "
            f"region: {host_procedure}"
        )
    else:
        host_part = (
            "No host service restarts were performed for this driver invocation "
            "(spark-worker executor state and MinIO server cache retained); "
            "run cold queries via the host CLI so minio/spark-worker restarts "
            "precede the session"
        )
    return (
        "Spark SQL cache cleared in-driver (catalog.clearCache plus fresh query "
        f"DataFrames); {host_part}; {HOST_PAGE_CACHE_LIMITATION}; "
        "cache_procedure_verified=False",
        False,
    )


def hadoop_file_statistics(spark: Any, uri: str, small_file_threshold: int) -> dict[str, Any]:
    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    filesystem = path.getFileSystem(hadoop_conf)
    files: list[tuple[str, int]] = []
    stack = [path]
    while stack:
        current = stack.pop()
        for status in filesystem.listStatus(current):
            if status.isDirectory():
                stack.append(status.getPath())
            else:
                files.append((status.getPath().toString(), int(status.getLen())))
    metadata_markers = (
        "/_delta_log/",
        "/metadata/",
        "/.hoodie/",
        "/manifests/",
        ".metadata.json",
        ".avro",
    )
    auxiliary_markers = ("/_SUCCESS", "/_committed_", "/_started_")
    data_sizes = [
        size
        for name, size in files
        if not any(marker in name for marker in metadata_markers)
        and not any(marker in name for marker in auxiliary_markers)
    ]
    metadata_sizes = [
        size for name, size in files if any(marker in name for marker in metadata_markers)
    ]
    sorted_sizes = sorted(data_sizes)

    def quantile(probability: float) -> float | None:
        if not sorted_sizes:
            return None
        position = (len(sorted_sizes) - 1) * probability
        lower = int(position)
        upper = min(lower + 1, len(sorted_sizes) - 1)
        fraction = position - lower
        return sorted_sizes[lower] * (1 - fraction) + sorted_sizes[upper] * fraction

    total = sum(data_sizes) + sum(metadata_sizes)
    return {
        "physical_bytes": total,
        "data_bytes": sum(data_sizes),
        "metadata_bytes": sum(metadata_sizes),
        "metadata_percent": (sum(metadata_sizes) / total * 100) if total else 0.0,
        "files_written": len(data_sizes),
        "average_file_size_bytes": (
            sum(data_sizes) / len(data_sizes) if data_sizes else None
        ),
        "min_file_size_bytes": min(data_sizes) if data_sizes else None,
        "p50_file_size_bytes": quantile(0.50),
        "p90_file_size_bytes": quantile(0.90),
        "p95_file_size_bytes": quantile(0.95),
        "max_file_size_bytes": max(data_sizes) if data_sizes else None,
        "small_file_count": sum(size < small_file_threshold for size in data_sizes),
    }
