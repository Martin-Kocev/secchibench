"""Spark-side load, validation, query, mutation, storage, and maintenance driver."""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import threading
import time
import uuid
from collections import defaultdict
from typing import Any

from secchibench.adapters import UnsupportedOperation
from secchibench.config import FORMATS
from secchibench.correctness import Check, refresh_correctness, require_valid
from secchibench.experiments import (
    concurrency_levels,
    parse_file_count_list,
    parse_fraction_list,
    parse_reader_count_list,
    query_schedule,
)
from secchibench.models import OperationRecord
from secchibench.results import ResultStore, environment_metadata
from secchibench.spark_eventlog import SparkEventLogCursor
from secchibench.spark_jobs.common import (
    OperationMeasurement,
    adapter,
    attach_operation_metrics,
    clear_spark_cache,
    configuration,
    hadoop_file_statistics,
    new_event_cursor,
    project_root,
    register_tpch_views,
    spark_environment,
    spark_session,
    timed_collect,
)
from secchibench.tpch import (
    PRIMARY_KEYS,
    SCHEMAS,
    TABLES,
    expected_row_counts,
    load_query,
    read_delete_keys,
    read_tbl,
    read_tbl_path,
    source_dataset_uri,
)


def _csv_strings(value: str) -> list[str]:
    values = [item.strip() for item in value.split(",") if item.strip()]
    if not values:
        raise argparse.ArgumentTypeError("expected at least one comma-separated value")
    return values


def _query_numbers(value: str) -> list[int]:
    try:
        queries = [int(item) for item in _csv_strings(value)]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("queries must be comma-separated integers") from exc
    if any(query < 1 or query > 22 for query in queries):
        raise argparse.ArgumentTypeError("TPC-H query numbers must be between 1 and 22")
    return queries


def _formats(value: str) -> list[str]:
    values = _csv_strings(value)
    invalid = sorted(set(values) - set(FORMATS))
    if invalid:
        raise argparse.ArgumentTypeError("unknown formats: " + ", ".join(invalid))
    return values


def _positive_float(value: str) -> float:
    number = float(value)
    if number <= 0 or not math.isfinite(number):
        raise argparse.ArgumentTypeError("must be a positive finite number")
    return number


def _positive_int(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def _nonnegative_int(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be non-negative")
    return number


def _add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scale-factor", required=True, type=_positive_float)
    parser.add_argument("--formats", required=True, type=_formats)
    parser.add_argument("--compression", default="snappy")
    parser.add_argument("--partitioning", default="none")
    parser.add_argument("--target-file-size-mb", type=_positive_int, default=128)
    parser.add_argument(
        "--table-mode", choices=("copy-on-write", "merge-on-read"), default="copy-on-write"
    )
    parser.add_argument("--spark-shuffle-partitions", type=_positive_int)
    parser.add_argument(
        "--adaptive-query-execution", choices=("true", "false"), default=None
    )
    parser.add_argument("--vectorized-reads", choices=("true", "false"), default=None)
    parser.add_argument("--ansi-mode", choices=("true", "false"), default=None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)

    load_parser = subparsers.add_parser("load", help="Bulk-load all TPC-H tables")
    _add_common(load_parser)
    load_parser.add_argument("--overwrite", action="store_true")

    validate_parser = subparsers.add_parser(
        "validate", help="Validate schemas, counts, keys, and cross-format aggregates"
    )
    _add_common(validate_parser)

    query_parser = subparsers.add_parser("query", help="Run TPC-H query repetitions")
    _add_common(query_parser)
    query_parser.add_argument("--queries", required=True, type=_query_numbers)
    query_parser.add_argument("--repetitions", type=_positive_int, default=5)
    query_parser.add_argument("--warmups", type=int, default=1)
    query_parser.add_argument("--cache-state", choices=("warm", "cold", "both"), default="warm")
    query_parser.add_argument(
        "--repetition-number",
        type=_positive_int,
        help="Measured repetition number when a driver runs a single repetition",
    )
    query_parser.add_argument("--seed", type=int, default=42)
    query_parser.add_argument("--experiment", default="baseline")
    query_parser.add_argument(
        "--read-mode", choices=("snapshot", "read-optimized"), default="snapshot"
    )

    storage_parser = subparsers.add_parser(
        "storage", help="Collect data, metadata, and physical file statistics"
    )
    _add_common(storage_parser)
    storage_parser.add_argument("--small-file-threshold-mb", type=_positive_int, default=16)
    storage_parser.add_argument("--phase", default="at-rest")

    mutate_parser = subparsers.add_parser("mutate", help="Apply deterministic batch mutations")
    _add_common(mutate_parser)
    mutate_parser.add_argument(
        "--operation", choices=("merge", "update", "delete", "insert", "rf1", "rf2"), required=True
    )
    mutate_parser.add_argument("--table", choices=TABLES, default="lineitem")
    mutate_parser.add_argument("--fraction", type=_positive_float, default=0.001)
    mutate_parser.add_argument("--batch-number", type=_positive_int, default=1)
    mutate_parser.add_argument("--experiment", default="mutations")

    compact_parser = subparsers.add_parser("compact", help="Run native format compaction")
    _add_common(compact_parser)
    compact_parser.add_argument("--table", choices=TABLES, default="lineitem")

    expire_parser = subparsers.add_parser("expire", help="Expire snapshots or obsolete files")
    _add_common(expire_parser)
    expire_parser.add_argument("--table", choices=TABLES, default="lineitem")
    expire_parser.add_argument("--retention-hours", type=_nonnegative_int, default=168)

    experiment_parser = subparsers.add_parser(
        "experiment", help="Run an advanced experiment family"
    )
    _add_common(experiment_parser)
    experiment_parser.add_argument(
        "--name",
        choices=(
            "incremental-refresh",
            "merge-size",
            "metadata-planning",
            "selectivity",
            "projection",
            "query-mode",
            "concurrency",
        ),
        required=True,
    )
    experiment_parser.add_argument("--queries", type=_query_numbers, default=[1, 6])
    experiment_parser.add_argument("--repetitions", type=_positive_int, default=5)
    experiment_parser.add_argument("--warmups", type=int, default=1)
    experiment_parser.add_argument("--seed", type=int, default=42)
    experiment_parser.add_argument("--steps", type=_positive_int, default=5)
    experiment_parser.add_argument(
        "--fractions", default="1,0.1,0.01,0.001,0.0001"
    )
    experiment_parser.add_argument(
        "--file-counts",
        type=parse_file_count_list,
        default=(2, 8, 32),
        help=(
            "positive physical data-file targets; metadata-planning replaces the "
            "lineitem baseline sequentially, one variant at a time"
        ),
    )
    experiment_parser.add_argument("--compact-after-step", type=int)
    experiment_parser.add_argument(
        "--readers", type=parse_reader_count_list, default=(0, 1, 2, 4)
    )
    experiment_parser.add_argument("--passes", type=_positive_int, default=3)
    experiment_parser.add_argument(
        "--repetition-number",
        type=_positive_int,
        help="Measured repetition number when a driver runs a single repetition",
    )
    return parser


def _store(args: argparse.Namespace) -> ResultStore:
    config = configuration()
    store = ResultStore(config.project.results_dir, args.run_id)
    if not (store.run_dir / "manifest.json").exists():
        store.initialize(
            {
                "invocation": "direct Spark driver",
                "profile": config.project.profile,
                "publication_eligible": config.project.publication_profile,
                "environment": environment_metadata(config.project.root),
            }
        )
    return store


def _spark(
    args: argparse.Namespace, app_name: str, options: dict[str, str] | None = None
) -> Any:
    return _apply_session_options(args, spark_session(app_name, options))


def _apply_session_options(args: argparse.Namespace, spark: Any) -> Any:
    if args.spark_shuffle_partitions is not None:
        spark.conf.set("spark.sql.shuffle.partitions", str(args.spark_shuffle_partitions))
    if args.adaptive_query_execution is not None:
        spark.conf.set("spark.sql.adaptive.enabled", args.adaptive_query_execution)
    if getattr(args, "ansi_mode", None) is not None:
        spark.conf.set("spark.sql.ansi.enabled", args.ansi_mode)
    if args.vectorized_reads is not None:
        spark.conf.set(
            "spark.sql.parquet.enableVectorizedReader",
            args.vectorized_reads,
        )
    return spark


def _resolve_spark(
    args: argparse.Namespace,
    app_name: str,
    spark: Any | None,
) -> tuple[Any, bool]:
    """Return a session and whether the current action owns its lifecycle."""
    if spark is not None:
        return spark, False
    return _spark(args, app_name), True


def _base_record(
    args: argparse.Namespace,
    operation: str,
    table_format: str | None = None,
    **values: Any,
) -> OperationRecord:
    config = configuration()
    return OperationRecord.create(
        run_id=args.run_id,
        operation=operation,
        profile=config.project.profile,
        publication_eligible=config.project.publication_profile,
        scale_factor=args.scale_factor,
        format=table_format,
        compression=args.compression,
        partitioning=args.partitioning,
        target_file_size_mb=args.target_file_size_mb,
        table_mode=args.table_mode,
        **values,
    )


def _format_adapter(args: argparse.Namespace, table_format: str) -> Any:
    return adapter(
        configuration(),
        table_format,
        compression=args.compression,
        partitioning=args.partitioning,
        target_file_size_mb=args.target_file_size_mb,
        table_mode=args.table_mode,
    )


def _merge_on_read_support_error(format_adapter: Any, table_mode: str | None) -> str | None:
    if table_mode == "merge-on-read" and not getattr(
        format_adapter, "supports_merge_on_read", False
    ):
        return f"{format_adapter.name} has no merge-on-read table implementation"
    return None


def _positive_file_count(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return value


def _apply_file_count_values(
    record: OperationRecord, requested_file_count: int, achieved_file_count: Any
) -> bool:
    record.requested_file_count = requested_file_count
    record.achieved_file_count = _positive_file_count(achieved_file_count)
    if record.achieved_file_count is None:
        record.finish(
            status="invalid",
            error=(
                "Could not measure the physical data-file count for requested "
                f"file count {requested_file_count}"
            ),
        )
        return False
    return True


def _apply_file_count_measurement(
    record: OperationRecord, requested_file_count: int, statistics: dict[str, Any]
) -> bool:
    return _apply_file_count_values(
        record, requested_file_count, statistics.get("files_written")
    )


_METADATA_QUERY_SPECS = (
    ("single-row", "l_orderkey = 1"),
    (
        "zone-map-range",
        "l_shipdate >= DATE '1992-01-01' AND l_shipdate < DATE '1992-02-01'",
    ),
)
_METADATA_PROJECTION = ["l_orderkey", "l_linenumber"]


def _metadata_materialization_frame(source_frame: Any, file_count: int) -> Any:
    """Arrange canonical rows into range-sorted physical file candidates."""
    return source_frame.repartitionByRange(file_count, "l_shipdate").sortWithinPartitions(
        "l_shipdate"
    )


def _reset_metadata_variant(format_adapter: Any, spark: Any) -> None:
    """Remove the previous variant before writing the next one.

    Plain Parquet deliberately keeps reset as an explicit lifecycle operation,
    so its overwrite writer is the scoped cleanup mechanism for this experiment.
    Transactional adapters must remove their old table path first so recursive
    inventory cannot mistake stale versions for the current treatment.
    """
    try:
        format_adapter.reset(spark, "lineitem")
    except UnsupportedOperation:
        if getattr(format_adapter, "name", None) != "parquet":
            raise


def _metadata_record_context(
    *,
    requested_file_count: int,
    achieved_file_count: int | None,
    query_id: str | None = None,
    predicate: str | None = None,
) -> dict[str, Any]:
    return {
        "metadata_planning": {
            "materialization_method": (
                "canonical lineitem source -> repartitionByRange(file_count, l_shipdate) "
                "-> sortWithinPartitions(l_shipdate) -> adapter load(overwrite=True)"
            ),
            "baseline_overwritten": True,
            "resident_variant_count": 1,
            "inventory_method": "recursive Hadoop inventory; files_written is data-file count",
            "requested_file_count": requested_file_count,
            "achieved_file_count": achieved_file_count,
            "query_id": query_id,
            "predicate": predicate,
        }
    }


def _metadata_planning_experiment(
    args: argparse.Namespace,
    spark: Any,
    store: ResultStore,
    cursor: SparkEventLogCursor,
    file_counts: tuple[int, ...],
) -> int:
    """Materialize and measure one physical file-count variant at a time."""
    config = configuration()
    source_uri = source_dataset_uri(config.storage.source_uri, args.scale_factor)
    source_frame = read_tbl(spark, "lineitem", source_uri)
    environment = spark_environment(spark)
    failures = 0
    for table_format in args.formats:
        format_adapter = _format_adapter(args, table_format)
        for requested_file_count in file_counts:
            storage_record = _base_record(
                args,
                "storage",
                table_format,
                table="lineitem",
                experiment="metadata-planning",
                workload_id=f"planning-files-{requested_file_count}",
                requested_file_count=requested_file_count,
                environment=environment,
            )
            storage_record.instrumentation = _metadata_record_context(
                requested_file_count=requested_file_count,
                achieved_file_count=None,
            )
            materialized = None
            try:
                _reset_metadata_variant(format_adapter, spark)
                candidate = _metadata_materialization_frame(
                    source_frame, requested_file_count
                )
                format_adapter.load(spark, "lineitem", candidate, overwrite=True)
                _release_session_resources(format_adapter, spark)
                with contextlib.suppress(Exception):
                    spark.catalog.clearCache()
                try:
                    statistics = hadoop_file_statistics(
                        spark,
                        format_adapter.storage_path("lineitem"),
                        args.target_file_size_mb * 1024 * 1024 // 8,
                    )
                except Exception as exc:  # noqa: BLE001 — preserve an invalid record
                    storage_record.finish(
                        status="invalid",
                        error=(
                            "Could not measure the physical data-file count for "
                            f"requested file count {requested_file_count}: "
                            f"{type(exc).__name__}: {exc}"
                        ),
                    )
                    failures += 1
                else:
                    for name, value in statistics.items():
                        setattr(storage_record, name, value)
                    measured = _apply_file_count_measurement(
                        storage_record, requested_file_count, statistics
                    )
                    storage_record.instrumentation = _metadata_record_context(
                        requested_file_count=requested_file_count,
                        achieved_file_count=storage_record.achieved_file_count,
                    )
                    if measured:
                        storage_record.finish()
                        materialized = format_adapter.read(
                            spark, "lineitem", read_mode="snapshot"
                        )
                        print(
                            json.dumps(
                                {
                                    "event": "metadata_planning_materialization",
                                    "format": table_format,
                                    "requested_file_count": requested_file_count,
                                    "achieved_file_count": storage_record.achieved_file_count,
                                },
                                sort_keys=True,
                            )
                        )
                    else:
                        failures += 1
            except UnsupportedOperation as exc:
                storage_record.finish(status="unsupported", error=str(exc))
            except Exception as exc:  # noqa: BLE001 — retain the failed variant record
                failures += 1
                storage_record.finish(
                    status="failed", error=f"{type(exc).__name__}: {exc}"
                )
            attach_operation_metrics(storage_record)
            store.append(storage_record)
            if materialized is None:
                continue

            achieved_file_count = storage_record.achieved_file_count
            for query_id, predicate in _METADATA_QUERY_SPECS:
                for repetition_index in range(args.warmups + args.repetitions):
                    warmup = repetition_index < args.warmups
                    repetition = (
                        repetition_index + 1
                        if warmup
                        else repetition_index - args.warmups + 1
                    )
                    # Build a fresh physical plan for every action. Spark's
                    # executed-plan SQL metrics are action-local, but reusing
                    # the same DataFrame can leave the scan metric at zero on
                    # later repetitions even though rows were read.
                    frame = materialized.where(predicate).select(
                        *_METADATA_PROJECTION
                    )
                    record = _direct_frame_record(
                        args,
                        spark,
                        store,
                        table_format,
                        frame,
                        experiment="metadata-planning",
                        workload_id=(
                            f"planning-files-{requested_file_count}-{query_id}"
                        ),
                        query_id=query_id,
                        repetition=repetition,
                        warmup=warmup,
                        projected_columns=_METADATA_PROJECTION,
                        requested_file_count=requested_file_count,
                        achieved_file_count=achieved_file_count,
                        metadata_context=_metadata_record_context(
                            requested_file_count=requested_file_count,
                            achieved_file_count=achieved_file_count,
                            query_id=query_id,
                            predicate=predicate,
                        ),
                        read_mode="snapshot",
                        cursor=cursor,
                    )
                    if record.status not in ("success", "unsupported"):
                        failures += 1
    return 1 if failures else 0


def load_action(args: argparse.Namespace) -> int:
    config = configuration()
    spark = _spark(args, f"secchibench-load-{args.run_id}")
    store = _store(args)
    source_uri = source_dataset_uri(config.storage.source_uri, args.scale_factor)
    environment = spark_environment(spark)
    cursor = new_event_cursor(spark)
    failures = 0
    try:
        for table_format in args.formats:
            format_adapter = _format_adapter(args, table_format)
            for table in TABLES:
                record = _base_record(args, "bulk-load", table_format, table=table)
                measurement = OperationMeasurement(spark, cursor)
                with measurement:
                    try:
                        support_error = _merge_on_read_support_error(
                            format_adapter, getattr(args, "table_mode", "copy-on-write")
                        )
                        if support_error is not None:
                            raise UnsupportedOperation(support_error)
                        frame = read_tbl(spark, table, source_uri)
                        rows = frame.count()
                        # Window aligned with the write timer: the source
                        # read above is outside both, so bytes_scanned covers
                        # the write only, exactly like wall_time_ms.
                        measurement.open_event_window()
                        start = time.perf_counter_ns()
                        format_adapter.load(spark, table, frame, overwrite=args.overwrite)
                        elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
                        measurement.close_event_window()
                        statistics = hadoop_file_statistics(
                            spark,
                            format_adapter.storage_path(table),
                            args.target_file_size_mb * 1024 * 1024 // 8,
                        )
                        record.wall_time_ms = elapsed_ms
                        record.rows_written = rows
                        record.rows_per_second = rows / (elapsed_ms / 1000) if elapsed_ms else None
                        for name, value in statistics.items():
                            setattr(record, name, value)
                        record.environment = environment
                        record.finish()
                    except UnsupportedOperation as exc:
                        record.finish(status="unsupported", error=str(exc))
                    except Exception as exc:
                        failures += 1
                        record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
                measurement.attach(record)
                store.append(record)
    finally:
        spark.stop()
    return 1 if failures else 0


def _wrap_to_int64(value: Any) -> int | None:
    """Reduce an exact sum to the signed 64-bit value a wrapping sum would give."""
    return None if value is None else (int(value) + 2**63) % 2**64 - 2**63


def _aggregate_signature(frame: Any, table: str) -> dict[str, Any]:
    from pyspark.sql import functions as functions

    keys = PRIMARY_KEYS[table]
    columns = [column.name for column in SCHEMAS[table]]
    aggregate = frame.agg(
        functions.count("*").alias("row_count"),
        functions.countDistinct(*keys).alias("distinct_keys"),
        # Summed as decimals: a sum of 64-bit hashes overflows, which is an error
        # in ANSI mode, the default from Spark 4.0.
        functions.sum(functions.xxhash64(*columns).cast("decimal(38,0)")).alias(
            "aggregate_xxhash64"
        ),
    ).collect()[0]
    signature = aggregate.asDict()
    signature["aggregate_xxhash64"] = _wrap_to_int64(signature["aggregate_xxhash64"])
    return signature


def validate_action(args: argparse.Namespace) -> int:
    spark = _spark(args, f"secchibench-validate-{args.run_id}")
    store = _store(args)
    expected = expected_row_counts(args.scale_factor)
    signatures: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    checks_by_format: dict[str, list[Check]] = defaultdict(list)
    spark_deltas: dict[str, Any] = {}
    cursor = new_event_cursor(spark)
    try:
        for table_format in args.formats:
            format_adapter = _format_adapter(args, table_format)
            # Open the window before this format's reads so earlier formats'
            # jobs never leak into its delta.
            cursor.mark()
            for table in TABLES:
                frame = format_adapter.read(spark, table)
                actual_schema = tuple(
                    (field.name, field.dataType.simpleString()) for field in frame.schema.fields
                )
                spark_type_aliases = {"long": "bigint"}
                expected_schema = tuple(
                    (
                        column.name,
                        spark_type_aliases.get(column.spark_type, column.spark_type),
                    )
                    for column in SCHEMAS[table]
                )
                signature = _aggregate_signature(frame, table)
                signatures[table_format][table] = signature
                checks_by_format[table_format].extend(
                    [
                        Check(
                            f"schema:{table}",
                            actual_schema == expected_schema,
                            expected_schema,
                            actual_schema,
                        ),
                        Check(
                            f"unique_keys:{table}",
                            signature["row_count"] == signature["distinct_keys"],
                            signature["row_count"],
                            signature["distinct_keys"],
                        ),
                    ]
                )
                if expected and table in expected:
                    checks_by_format[table_format].append(
                        Check(
                            f"expected_count:{table}",
                            signature["row_count"] == expected[table],
                            expected[table],
                            signature["row_count"],
                        )
                    )
            # Attribute this format's read jobs before the next format runs:
            # the cursor offsets advance here, so deltas never mix formats.
            spark_deltas[table_format] = cursor.collect_delta()
        baseline_format = args.formats[0]
        for table_format in args.formats:
            for table in TABLES:
                checks_by_format[table_format].append(
                    Check(
                        f"cross_format_signature:{table}",
                        signatures[table_format][table] == signatures[baseline_format][table],
                        signatures[baseline_format][table],
                        signatures[table_format][table],
                    )
                )
        failed = 0
        for table_format in args.formats:
            checks = checks_by_format[table_format]
            record = _base_record(
                args,
                "validation",
                table_format,
                correctness_checks={check.name: check.as_dict() for check in checks},
            )
            record.instrumentation = {"table_signatures": signatures[table_format]}
            try:
                require_valid(checks)
                record.finish()
            except RuntimeError as exc:
                failed += 1
                record.finish(status="invalid", error=str(exc))
            spark_metrics, spark_note = spark_deltas.get(table_format, (None, None))
            attach_operation_metrics(
                record, spark_metrics=spark_metrics, spark_note=spark_note
            )
            store.append(record)
        return 1 if failed else 0
    finally:
        spark.stop()


def _run_queries(
    args: argparse.Namespace,
    *,
    experiment: str,
    read_modes: dict[str, str] | None = None,
    spark: Any | None = None,
) -> int:
    repetition_number = getattr(args, "repetition_number", None)
    if args.cache_state == "both":
        raise ValueError(
            "direct Spark drivers cannot run both cache states; use the host CLI"
        )
    if args.cache_state == "cold":
        if repetition_number is None:
            raise ValueError(
                "cold driver invocations require one action after a reset and --repetition-number"
            )
        if args.repetitions != 1 or args.warmups != 0 or len(args.queries) != 1:
            raise ValueError(
                "cold driver invocations require one action: "
                "one query, --repetitions 1, and --warmups 0"
            )
    elif repetition_number is not None and args.repetitions != 1:
        raise ValueError("--repetition-number requires --repetitions 1")
    spark, owns_spark = _resolve_spark(args, f"secchibench-query-{args.run_id}", spark)
    store = _store(args)
    cache_states = ("cold", "warm") if args.cache_state == "both" else (args.cache_state,)
    schedule = query_schedule(
        experiment=experiment,
        formats=args.formats,
        queries=args.queries,
        repetitions=args.repetitions,
        warmups=args.warmups,
        cache_states=cache_states,
        seed=args.seed,
        repetition_start=repetition_number or 1,
    )
    records: list[OperationRecord] = []
    hashes: dict[tuple[int, int, bool, str], dict[str, str]] = defaultdict(dict)
    environment = spark_environment(spark)
    cursor = new_event_cursor(spark)
    try:
        for spec in schedule:
            read_mode = (read_modes or {}).get(spec.table_format, getattr(args, "read_mode", "snapshot"))
            record = _base_record(
                args,
                "query",
                spec.table_format,
                query_id=f"Q{spec.query_number}",
                experiment=experiment,
                workload_id=f"tpch-q{spec.query_number:02d}",
                repetition=spec.repetition,
                warmup=spec.warmup,
                cache_state=spec.cache_state,
                random_seed=args.seed,
                read_mode=read_mode,
            )
            measurement = OperationMeasurement(spark, cursor)
            format_adapter: Any | None = None
            with measurement:
                try:
                    procedure, verified = clear_spark_cache(spark, spec.cache_state)
                    record.cache_procedure = procedure
                    record.cache_procedure_verified = verified
                    format_adapter = _format_adapter(args, spec.table_format)
                    _release_session_resources(format_adapter, spark)
                    register_tpch_views(spark, format_adapter, read_mode=read_mode)
                    sql = load_query(project_root(), int(spec.query_number))
                    # The event window opens here, aligned with the perf
                    # region inside timed_collect: view registration and
                    # cache clearing stay outside and are never attributed.
                    measurement.open_event_window()
                    (
                        rows,
                        planning_ms,
                        execution_ms,
                        digest,
                        instrumentation,
                        scan_counts,
                    ) = timed_collect(spark.sql(sql))
                    measurement.close_event_window()
                    record.planning_time_ms = planning_ms
                    record.execution_time_ms = execution_ms
                    record.wall_time_ms = planning_ms + execution_ms
                    record.rows_returned = len(rows)
                    record.result_hash = digest
                    record.result_hash_algorithm = "SHA-256 over sorted canonical JSON rows"
                    record.files_scanned = scan_counts.get("files_scanned")
                    record.partitions_scanned = scan_counts.get("partitions_scanned")
                    record.instrumentation = instrumentation
                    record.environment = environment
                    record.finish()
                    key = (
                        int(spec.query_number),
                        spec.repetition,
                        spec.warmup,
                        spec.cache_state,
                    )
                    hashes[key][spec.table_format] = digest
                except Exception as exc:
                    record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
            measurement.attach(record)
            records.append(record)
        for key, values in hashes.items():
            if len(values) != len(args.formats) or len(set(values.values())) != 1:
                for record in records:
                    record_key = (
                        int(record.query_id[1:]) if record.query_id else -1,
                        record.repetition,
                        record.warmup,
                        record.cache_state,
                    )
                    if record_key == key and record.status == "success":
                        record.valid = False
                        record.status = "invalid"
                        record.error = f"Cross-format result hash mismatch: {values}"
        for record in records:
            store.append(record)
        return 1 if any(record.status not in ("success", "unsupported") for record in records) else 0
    finally:
        if owns_spark:
            spark.stop()


def query_action(args: argparse.Namespace) -> int:
    if args.warmups < 0:
        raise ValueError("--warmups must be non-negative")
    return _run_queries(args, experiment=args.experiment)


def storage_action(args: argparse.Namespace, *, spark: Any | None = None) -> int:
    spark, owns_spark = _resolve_spark(args, f"secchibench-storage-{args.run_id}", spark)
    store = _store(args)
    environment = spark_environment(spark)
    failures = 0
    try:
        for table_format in args.formats:
            format_adapter = _format_adapter(args, table_format)
            for table in TABLES:
                record = _base_record(
                    args,
                    "storage",
                    table_format,
                    table=table,
                    experiment=args.phase,
                    environment=environment,
                )
                try:
                    statistics = hadoop_file_statistics(
                        spark,
                        format_adapter.storage_path(table),
                        args.small_file_threshold_mb * 1024 * 1024,
                    )
                    for name, value in statistics.items():
                        setattr(record, name, value)
                    record.finish()
                except Exception as exc:
                    failures += 1
                    record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
                # Storage lists objects via the Hadoop filesystem API and runs
                # no Spark jobs: Spark fields stay null with that note, while
                # thermal evidence is still observed.
                attach_operation_metrics(record)
                store.append(record)
        return 1 if failures else 0
    finally:
        if owns_spark:
            spark.stop()


def _mutation_source(frame: Any, table: str, fraction: float) -> Any:
    from pyspark.sql import functions as functions

    keys = PRIMARY_KEYS[table]
    threshold = max(1, int(fraction * 1_000_000))
    predicate = functions.pmod(functions.xxhash64(*keys), functions.lit(1_000_000)) < threshold
    selected = frame.where(predicate)
    if "l_comment" in frame.columns:
        selected = selected.withColumn(
            "l_comment", functions.concat(functions.col("l_comment"), functions.lit(" [RF]"))
        )
    elif "o_comment" in frame.columns:
        selected = selected.withColumn(
            "o_comment", functions.concat(functions.col("o_comment"), functions.lit(" [RF]"))
        )
    return selected


def _mutation_source_query(
    target: str, columns: list[str], table: str, fraction: float
) -> str:
    """Return the rows of :func:`_mutation_source` as a query on ``target``.

    Spark 4.1 cannot plan a MERGE whose source is a temporary view of the
    Iceberg table being merged into (SPARK-57539). The query has no view.
    """
    threshold = max(1, int(fraction * 1_000_000))
    selected = ", ".join(
        f"concat({name}, ' [RF]') AS {name}" if name in ("l_comment", "o_comment") else name
        for name in columns
    )
    keys = ", ".join(PRIMARY_KEYS[table])
    return (
        f"SELECT {selected} FROM {target} WHERE pmod(xxhash64({keys}), 1000000) < {threshold}"
    )


def _release_session_resources(format_adapter: Any, spark: Any) -> None:
    release = getattr(format_adapter, "release_session_resources", None)
    if release is not None:
        release(spark)


def _single_table_mutation_checks(
    *,
    operation: str,
    table: str,
    before_count: int,
    after_count: int,
    expected_changed: int,
    distinct_keys: int,
) -> dict[str, Any]:
    if operation == "delete":
        expected_after = before_count - expected_changed
        actual_changed = before_count - after_count
        change_basis = "observed_row_count_delta"
    else:
        expected_after = before_count
        actual_changed = expected_changed
        change_basis = "selected_source_rows"
    table_check = {
        "before_count": before_count,
        "expected_changed_count": expected_changed,
        "actual_changed_count": actual_changed,
        "expected_after_count": expected_after,
        "actual_after_count": after_count,
        "distinct_business_keys": distinct_keys,
        "change_basis": change_basis,
        "passed": after_count == expected_after and distinct_keys == after_count,
    }
    return {
        "operation": operation,
        "tables": {table: table_check},
        "actual_rows_changed": actual_changed,
        "passed": table_check["passed"],
    }


def _matching_key_count(frame: Any, key_frame: Any, target_key: str, source_key: str) -> int:
    return frame.join(
        key_frame,
        frame[target_key] == key_frame[source_key],
        "inner",
    ).count()


def mutate_action(args: argparse.Namespace, *, spark: Any | None = None) -> int:
    if args.fraction > 1:
        raise ValueError("--fraction must be at most 1")
    spark, owns_spark = _resolve_spark(args, f"secchibench-mutate-{args.run_id}", spark)
    store = _store(args)
    environment = spark_environment(spark)
    failures = 0
    cursor = new_event_cursor(spark)
    try:
        for table_format in args.formats:
            baseline_state = getattr(args, "baseline_state", None)
            if isinstance(baseline_state, dict):
                baseline_state = baseline_state.get(table_format)
            baseline_errors = getattr(args, "baseline_errors", None)
            if isinstance(baseline_errors, dict):
                baseline_error = baseline_errors.get(table_format)
            else:
                baseline_error = baseline_errors
            record = _base_record(
                args,
                args.operation,
                table_format,
                table=args.table,
                experiment=args.experiment,
                workload_id=f"{args.operation}-{args.table}",
                baseline_state=baseline_state,
                # The mutated fraction is the independent variable of the
                # merge-size family; without it in a grouped field the analyzer
                # pools every fraction into one summary group.
                selectivity_requested=args.fraction,
                environment=environment,
            )
            format_adapter = _format_adapter(args, table_format)
            measurement = OperationMeasurement(spark, cursor)
            measurement.start()
            try:
                if baseline_error:
                    raise RuntimeError(
                        "merge-size baseline preparation failed: " + str(baseline_error)
                    )
                support_error = _merge_on_read_support_error(
                    format_adapter, getattr(args, "table_mode", "copy-on-write")
                )
                if support_error is not None:
                    raise UnsupportedOperation(support_error)
                if not format_adapter.supports_mutations:
                    raise UnsupportedOperation(
                        "Parquet mutation excluded: no native ACID operation; no rewrite is substituted"
                    )
                if args.operation == "rf1":
                    source_root = source_dataset_uri(
                        configuration().storage.source_uri, args.scale_factor
                    )
                    refresh_root = f"{source_root}/refresh"
                    before_counts: dict[str, int] = {}
                    expected_changes: dict[str, int] = {}
                    refresh_views: dict[str, str] = {}
                    for refresh_table in ("orders", "lineitem"):
                        format_adapter.prepare_mutation(spark, refresh_table)
                        before_frame = format_adapter.read(spark, refresh_table)
                        before_counts[refresh_table] = before_frame.count()
                        refresh_frame = read_tbl_path(
                            spark,
                            refresh_table,
                            f"{refresh_root}/{refresh_table}.tbl.u{args.batch_number}",
                        )
                        expected_changes[refresh_table] = refresh_frame.count()
                        refresh_view = f"rf1_{refresh_table}_{uuid.uuid4().hex}"
                        refresh_frame.createOrReplaceTempView(refresh_view)
                        refresh_views[refresh_table] = refresh_view
                    measurement.open_event_window()
                    start = time.perf_counter_ns()
                    for refresh_table in ("orders", "lineitem"):
                        format_adapter.insert(spark, refresh_table, refresh_views[refresh_table])
                    elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
                    measurement.close_event_window()
                    _release_session_resources(format_adapter, spark)
                    after_counts: dict[str, int] = {}
                    distinct_keys: dict[str, int] = {}
                    for refresh_table in ("orders", "lineitem"):
                        after_frame = format_adapter.read(spark, refresh_table)
                        after_counts[refresh_table] = after_frame.count()
                        distinct_keys[refresh_table] = (
                            after_frame.select(*PRIMARY_KEYS[refresh_table]).distinct().count()
                        )
                    checks = refresh_correctness(
                        operation="rf1",
                        before_counts=before_counts,
                        after_counts=after_counts,
                        expected_changes=expected_changes,
                        distinct_keys=distinct_keys,
                    )
                    record.table = "orders+lineitem"
                    record.rows_changed = checks["actual_rows_changed"]
                    record.wall_time_ms = elapsed_ms
                    record.rows_per_second = (
                        record.rows_changed / (elapsed_ms / 1000) if elapsed_ms else None
                    )
                    record.correctness_checks = checks
                    if checks["passed"]:
                        record.finish()
                    else:
                        failures += 1
                        record.finish(
                            status="invalid",
                            error="RF1 row-count or duplicate-key correctness gate failed",
                        )
                    measurement.stop()
                    measurement.attach(record)
                    store.append(record)
                    _release_session_resources(format_adapter, spark)
                    continue
                if args.operation == "rf2":
                    source_root = source_dataset_uri(
                        configuration().storage.source_uri, args.scale_factor
                    )
                    delete_keys = read_delete_keys(
                        spark,
                        f"{source_root}/refresh/delete.{args.batch_number}",
                    )
                    delete_keys = delete_keys.select("o_orderkey").distinct()
                    delete_key_count = delete_keys.count()
                    delete_view = f"rf2_delete_{uuid.uuid4().hex}"
                    delete_keys.createOrReplaceTempView(delete_view)
                    target_keys = {
                        "lineitem": ("l_orderkey", "o_orderkey"),
                        "orders": ("o_orderkey", "o_orderkey"),
                    }
                    before_counts = {}
                    expected_changes = {}
                    for mutation_table, (target_key, source_key) in target_keys.items():
                        format_adapter.prepare_mutation(spark, mutation_table)
                        before_frame = format_adapter.read(spark, mutation_table)
                        before_counts[mutation_table] = before_frame.count()
                        expected_changes[mutation_table] = _matching_key_count(
                            before_frame,
                            delete_keys,
                            target_key,
                            source_key,
                        )
                    measurement.open_event_window()
                    start = time.perf_counter_ns()
                    format_adapter.delete_by_key_view(
                        spark,
                        "lineitem",
                        delete_view,
                        "l_orderkey",
                        "o_orderkey",
                    )
                    format_adapter.delete_by_key_view(
                        spark,
                        "orders",
                        delete_view,
                        "o_orderkey",
                        "o_orderkey",
                    )
                    elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
                    measurement.close_event_window()
                    _release_session_resources(format_adapter, spark)
                    after_counts = {}
                    distinct_keys = {}
                    after_frames: dict[str, Any] = {}
                    for mutation_table in target_keys:
                        after_frame = format_adapter.read(spark, mutation_table)
                        after_frames[mutation_table] = after_frame
                        after_counts[mutation_table] = after_frame.count()
                        distinct_keys[mutation_table] = (
                            after_frame.select(*PRIMARY_KEYS[mutation_table]).distinct().count()
                        )
                    orphan_lineitem_count = _matching_key_count(
                        after_frames["lineitem"],
                        delete_keys,
                        "l_orderkey",
                        "o_orderkey",
                    )
                    checks = refresh_correctness(
                        operation="rf2",
                        before_counts=before_counts,
                        after_counts=after_counts,
                        expected_changes=expected_changes,
                        distinct_keys=distinct_keys,
                        orphan_lineitem_count=orphan_lineitem_count,
                    )
                    checks["distinct_delete_key_count"] = delete_key_count
                    record.table = "orders+lineitem"
                    record.rows_changed = checks["actual_rows_changed"]
                    record.wall_time_ms = elapsed_ms
                    record.rows_per_second = (
                        record.rows_changed / (elapsed_ms / 1000) if elapsed_ms else None
                    )
                    record.correctness_checks = checks
                    if checks["passed"]:
                        record.finish()
                    else:
                        failures += 1
                        record.finish(
                            status="invalid",
                            error="RF2 row-count, duplicate-key, or orphan-lineitem correctness gate failed",
                        )
                    measurement.stop()
                    measurement.attach(record)
                    store.append(record)
                    _release_session_resources(format_adapter, spark)
                    continue
                format_adapter.prepare_mutation(spark, args.table)
                frame = format_adapter.read(spark, args.table)
                before_count = frame.count()
                source = _mutation_source(frame, args.table, args.fraction)
                changed = source.count()
                source_view = f"mutation_source_{uuid.uuid4().hex}"
                source.createOrReplaceTempView(source_view)
                source_query = (
                    _mutation_source_query(
                        format_adapter.sql_target(args.table),
                        frame.columns,
                        args.table,
                        args.fraction,
                    )
                    if table_format == "iceberg"
                    else None
                )
                keys = PRIMARY_KEYS[args.table]
                threshold = max(1, int(args.fraction * 1_000_000))
                predicate = (
                    f"pmod(xxhash64({', '.join(keys)}), 1000000) < {threshold}"
                )
                measurement.open_event_window()
                start = time.perf_counter_ns()
                if args.operation == "merge":
                    format_adapter.merge(spark, args.table, source_view, source_query)
                elif args.operation == "insert":
                    raise UnsupportedOperation(
                        "Use RF1 for referentially valid inserts; selected existing rows would duplicate keys"
                    )
                elif args.operation == "update":
                    comment = "l_comment" if args.table == "lineitem" else None
                    if comment is None:
                        raise UnsupportedOperation(
                            "Generic UPDATE is restricted to lineitem to keep semantics identical"
                        )
                    format_adapter.update(
                        spark,
                        args.table,
                        predicate,
                        "l_comment = concat(l_comment, ' [UPDATE]')",
                    )
                elif args.operation in ("delete", "rf2"):
                    format_adapter.delete(spark, args.table, predicate)
                elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
                measurement.close_event_window()
                after_frame = format_adapter.read(spark, args.table)
                after_count = after_frame.count()
                distinct_keys = after_frame.select(*PRIMARY_KEYS[args.table]).distinct().count()
                checks = _single_table_mutation_checks(
                    operation=args.operation,
                    table=args.table,
                    before_count=before_count,
                    after_count=after_count,
                    expected_changed=changed,
                    distinct_keys=distinct_keys,
                )
                record.wall_time_ms = elapsed_ms
                record.rows_changed = checks["actual_rows_changed"]
                record.rows_per_second = (
                    record.rows_changed / (elapsed_ms / 1000) if elapsed_ms else None
                )
                record.correctness_checks = checks
                if checks["passed"]:
                    record.finish()
                else:
                    record.finish(
                        status="invalid",
                        error="Mutation row-count or duplicate-key correctness gate failed",
                    )
                    failures += 1
            except UnsupportedOperation as exc:
                record.finish(status="unsupported", error=str(exc))
            except Exception as exc:
                failures += 1
                record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
            measurement.stop()
            measurement.attach(record)
            store.append(record)
            _release_session_resources(format_adapter, spark)
        return 1 if failures else 0
    finally:
        if owns_spark:
            spark.stop()


def maintenance_action(
    args: argparse.Namespace,
    operation: str,
    *,
    spark: Any | None = None,
) -> int:
    spark, owns_spark = _resolve_spark(args, f"secchibench-{operation}-{args.run_id}", spark)
    store = _store(args)
    environment = spark_environment(spark)
    failures = 0
    cursor = new_event_cursor(spark)
    try:
        for table_format in args.formats:
            record = _base_record(
                args,
                operation,
                table_format,
                table=args.table,
                experiment=getattr(args, "experiment", None),
                environment=environment,
            )
            format_adapter = _format_adapter(args, table_format)
            before = hadoop_file_statistics(
                spark, format_adapter.storage_path(args.table), 16 * 1024 * 1024
            )
            measurement = OperationMeasurement(spark, cursor)
            with measurement:
                try:
                    measurement.open_event_window()
                    start = time.perf_counter_ns()
                    maintenance_result = None
                    if operation == "compact":
                        maintenance_result = format_adapter.compact(spark, args.table)
                    else:
                        format_adapter.expire(spark, args.table, args.retention_hours)
                    elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
                    measurement.close_event_window()
                    after = hadoop_file_statistics(
                        spark, format_adapter.storage_path(args.table), 16 * 1024 * 1024
                    )
                    record.wall_time_ms = elapsed_ms
                    record.physical_bytes = after["physical_bytes"]
                    record.data_bytes = after["data_bytes"]
                    record.metadata_bytes = after["metadata_bytes"]
                    record.stale_bytes = max(
                        0, int(before["physical_bytes"]) - int(after["physical_bytes"])
                    )
                    record.instrumentation = {"before": before, "after": after}
                    if maintenance_result is not None:
                        # Adapter-reported evidence that work was performed, so
                        # a timed no-op cannot pass as a successful maintenance.
                        record.instrumentation["maintenance_result"] = maintenance_result
                    record.finish()
                except UnsupportedOperation as exc:
                    record.finish(status="unsupported", error=str(exc))
                except Exception as exc:
                    failures += 1
                    record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
            measurement.attach(record)
            store.append(record)
        return 1 if failures else 0
    finally:
        if owns_spark:
            spark.stop()


def _direct_frame_record(
    args: argparse.Namespace,
    spark: Any,
    store: ResultStore,
    table_format: str,
    frame: Any,
    *,
    experiment: str,
    workload_id: str,
    query_id: str | None = None,
    repetition: int,
    warmup: bool,
    selectivity_requested: float | None = None,
    projected_columns: list[str] | None = None,
    requested_file_count: int | None = None,
    achieved_file_count: int | None = None,
    metadata_context: dict[str, Any] | None = None,
    read_mode: str = "snapshot",
    cursor: SparkEventLogCursor | None = None,
) -> OperationRecord:
    record = _base_record(
        args,
        "query",
        table_format,
        experiment=experiment,
        workload_id=workload_id,
        query_id=query_id,
        repetition=repetition,
        warmup=warmup,
        cache_state="warm",
        random_seed=args.seed,
        selectivity_requested=selectivity_requested,
        projected_columns=projected_columns,
        requested_file_count=requested_file_count,
        achieved_file_count=achieved_file_count,
        read_mode=read_mode,
    )
    measurement = OperationMeasurement(spark, cursor)
    with measurement:
        try:
            measurement.open_event_window()
            rows, planning_ms, execution_ms, digest, instrumentation, scan_counts = timed_collect(
                frame
            )
            measurement.close_event_window()
            record.planning_time_ms = planning_ms
            record.execution_time_ms = execution_ms
            record.wall_time_ms = planning_ms + execution_ms
            record.rows_returned = len(rows)
            record.result_hash = digest
            record.result_hash_algorithm = "SHA-256 over sorted canonical JSON rows"
            record.files_scanned = scan_counts.get("files_scanned")
            record.partitions_scanned = scan_counts.get("partitions_scanned")
            record.instrumentation = {
                **(instrumentation or {}),
                **(metadata_context or {}),
            }
            if requested_file_count is not None:
                _apply_file_count_values(record, requested_file_count, achieved_file_count)
            else:
                record.finish()
        except Exception as exc:
            record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
    measurement.attach(record)
    store.append(record)
    return record


def _merge_size_baseline_state(fraction: float) -> str:
    return f"fresh-canonical-lineitem:merge-size-fraction={fraction:g}"


def _prepare_merge_size_baseline(
    args: argparse.Namespace,
    spark: Any,
    fraction: float,
) -> tuple[dict[str, str], dict[str, str]]:
    """Reset and reload each supported format before one merge-size cell."""
    config = configuration()
    source_uri = source_dataset_uri(config.storage.source_uri, args.scale_factor)
    baseline_state = _merge_size_baseline_state(fraction)
    states: dict[str, str] = {}
    errors: dict[str, str] = {}
    for table_format in args.formats:
        format_adapter = _format_adapter(args, table_format)
        if (
            _merge_on_read_support_error(
                format_adapter, getattr(args, "table_mode", "copy-on-write")
            )
            is not None
        ):
            states[table_format] = (
                f"not-applicable:{table_format}-merge-on-read-unsupported"
            )
            continue
        if not format_adapter.supports_mutations:
            states[table_format] = f"not-applicable:{table_format}-native-mutation-unsupported"
            continue
        try:
            format_adapter.reset(spark, "lineitem")
            frame = read_tbl(spark, "lineitem", source_uri)
            format_adapter.load(spark, "lineitem", frame, overwrite=False)
        except Exception as exc:  # noqa: BLE001 — recorded on the cell, never measured
            states[table_format] = f"preparation-failed:{baseline_state}"
            errors[table_format] = f"{type(exc).__name__}: {exc}"
        else:
            states[table_format] = baseline_state
    return states, errors


def experiment_action(
    args: argparse.Namespace,
    *,
    spark_factory: Any | None = None,
) -> int:
    if args.warmups < 0:
        raise ValueError("--warmups must be non-negative")
    if args.name in ("selectivity", "projection", "metadata-planning", "query-mode"):
        return analytical_experiment(args)
    if args.name == "concurrency":
        return _concurrency_experiment(args)
    fractions = parse_fraction_list(args.fractions)
    factory = _spark if spark_factory is None else spark_factory
    # The host CLI invokes this driver once per format. Reuse is therefore
    # scoped to one format submission and cannot combine Delta and Hudi catalogs.
    spark = factory(args, f"secchibench-{args.name}-{args.run_id}")
    try:
        if args.name == "merge-size":
            statuses = []
            for fraction in fractions:
                baseline_states, baseline_errors = _prepare_merge_size_baseline(
                    args, spark, fraction
                )
                mutation_args = argparse.Namespace(
                    **{
                        **vars(args),
                        "operation": "merge",
                        "table": "lineitem",
                        "fraction": fraction,
                        "batch_number": 1,
                        "experiment": "merge-size",
                        "baseline_state": baseline_states,
                        "baseline_errors": baseline_errors,
                    }
                )
                statuses.append(mutate_action(mutation_args, spark=spark))
            return max(statuses, default=0)
        statuses = []
        fraction = fractions[-1]
        for step in range(1, args.steps + 1):
            mutation_args = argparse.Namespace(
                **{
                    **vars(args),
                    "operation": "merge",
                    "table": "lineitem",
                    "fraction": fraction,
                    "batch_number": step,
                    "experiment": f"incremental-refresh-step-{step}",
                }
            )
            statuses.append(mutate_action(mutation_args, spark=spark))
            query_args = argparse.Namespace(
                **{
                    **vars(args),
                    "cache_state": "warm",
                    "experiment": "incremental-refresh",
                    "read_mode": "snapshot",
                }
            )
            statuses.append(
                _run_queries(
                    query_args,
                    experiment=f"incremental-refresh-step-{step}",
                    spark=spark,
                )
            )
            if args.compact_after_step == step:
                compact_args = argparse.Namespace(
                    **{
                        **vars(args),
                        "table": "lineitem",
                        # Without this the record is indistinguishable from a
                        # standalone compaction of the same table, and the two
                        # are pooled into one summary group.
                        "experiment": f"incremental-refresh-step-{step}",
                    }
                )
                statuses.append(maintenance_action(compact_args, "compact", spark=spark))
        return max(statuses, default=0)
    finally:
        spark.stop()


# Commits measured when the writer runs without readers.
_WRITER_ALONE_COMMITS = 3
_CONCURRENT_ATTRIBUTION = {
    "limitation": (
        "Operations overlap, so Spark and container metrics are recorded for the "
        "whole window in the concurrent-window record, not per operation."
    )
}


def _reload_lineitem(args: argparse.Namespace, spark: Any, format_adapter: Any) -> None:
    source_uri = source_dataset_uri(configuration().storage.source_uri, args.scale_factor)
    frame = read_tbl(spark, "lineitem", source_uri)
    if format_adapter.supports_mutations:
        format_adapter.reset(spark, "lineitem")
        format_adapter.load(spark, "lineitem", frame, overwrite=False)
    else:
        # Parquet has no table to drop; its files are simply replaced.
        format_adapter.load(spark, "lineitem", frame, overwrite=True)


def _concurrent_query(
    args: argparse.Namespace,
    session: Any,
    format_adapter: Any,
    *,
    experiment: str,
    query: int,
    repetition: int,
    warmup: bool,
) -> OperationRecord:
    """Run one query against the newest committed version of lineitem."""
    record = _base_record(
        args,
        "query",
        format_adapter.name,
        query_id=f"Q{query}",
        experiment=experiment,
        workload_id=f"tpch-q{query:02d}",
        repetition=repetition,
        warmup=warmup,
        cache_state="warm",
        random_seed=args.seed,
        read_mode="snapshot",
    )
    try:
        format_adapter.register_view(session, "lineitem")
        rows, planning_ms, execution_ms, digest, instrumentation, scan_counts = timed_collect(
            session.sql(load_query(project_root(), query))
        )
        record.planning_time_ms = planning_ms
        record.execution_time_ms = execution_ms
        record.wall_time_ms = planning_ms + execution_ms
        record.rows_returned = len(rows)
        record.result_hash = digest
        record.result_hash_algorithm = "SHA-256 over sorted canonical JSON rows"
        record.files_scanned = scan_counts.get("files_scanned")
        record.partitions_scanned = scan_counts.get("partitions_scanned")
        record.instrumentation = instrumentation
        record.finish()
    except Exception as exc:  # noqa: BLE001 - a failed read is a result here
        record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
    return record


def _mark_inconsistent_reads(records: list[OperationRecord]) -> None:
    """Invalidate reads that differ from the first read of the same query.

    The writer changes only ``l_comment``, which no TPC-H query reads, so every
    committed version of the table gives the same answer. A different answer
    means that a reader saw a partial commit.
    """
    reference: dict[str | None, str | None] = {}
    for record in records:
        if record.operation != "query" or record.status != "success":
            continue
        expected = reference.setdefault(record.query_id, record.result_hash)
        if record.result_hash != expected:
            record.valid = False
            record.finish(
                status="invalid",
                error=f"Inconsistent read: expected {expected}, got {record.result_hash}",
            )


def _concurrency_level(
    args: argparse.Namespace,
    spark: Any,
    format_adapter: Any,
    cursor: SparkEventLogCursor,
    *,
    readers: int,
    writer: bool,
    repetition: int,
) -> list[OperationRecord]:
    """Measure one level: ``readers`` parallel readers, optionally with one writer."""
    experiment = f"concurrency-{readers}r{int(writer)}w"
    fraction = parse_fraction_list(args.fractions)[-1]
    reads_per_driver = readers * args.passes
    first_read = (repetition - 1) * reads_per_driver + 1
    warmup_labels = [
        ((repetition - 1) * args.warmups + index + 1, True)
        for index in range(args.warmups if readers else 0)
    ]

    def merge_record(operation: str = "merge", number: int | None = None) -> OperationRecord:
        return _base_record(
            args,
            operation,
            format_adapter.name,
            table="lineitem",
            experiment=experiment,
            workload_id="merge-lineitem",
            repetition=number,
            selectivity_requested=fraction,
            random_seed=args.seed,
        )

    unsupported = _merge_on_read_support_error(format_adapter, args.table_mode)
    if unsupported is None and writer and not format_adapter.supports_mutations:
        unsupported = (
            "Parquet mutation excluded: no native ACID operation; no rewrite is substituted"
        )
    if unsupported is not None:
        # Recorded per cell so that the cross-format gate sees an explained gap.
        gaps = [merge_record(number=repetition)] if writer else []
        read_labels = [(first_read + read, False) for read in range(reads_per_driver)]
        for label, warmup in warmup_labels + read_labels:
            for query in args.queries:
                gaps.append(
                    _base_record(
                        args,
                        "query",
                        format_adapter.name,
                        query_id=f"Q{query}",
                        experiment=experiment,
                        workload_id=f"tpch-q{query:02d}",
                        repetition=label,
                        warmup=warmup,
                        cache_state="warm",
                        read_mode="snapshot",
                    )
                )
        for record in gaps:
            record.finish(status="unsupported", error=unsupported)
        return gaps

    _reload_lineitem(args, spark, format_adapter)
    _release_session_resources(format_adapter, spark)
    register_tpch_views(spark, format_adapter)
    records = [
        _concurrent_query(
            args,
            spark,
            format_adapter,
            experiment=experiment,
            query=query,
            repetition=label,
            warmup=warmup,
        )
        for label, warmup in warmup_labels
        for query in args.queries
    ]

    source_view = f"concurrent_source_{uuid.uuid4().hex}"
    rows_changed = row_count = 0
    if writer:
        format_adapter.prepare_mutation(spark, "lineitem")
        frame = format_adapter.read(spark, "lineitem")
        row_count = frame.count()
        # Materialized before the window: every commit writes the same rows, and
        # reading the source never competes with the readers. A checkpoint also
        # drops the reference to the target table, unlike a cached view, which
        # Spark 4.1 cannot use as a MERGE source (SPARK-57539).
        source = _mutation_source(frame, "lineitem", fraction).localCheckpoint()
        rows_changed = source.count()
        source.createOrReplaceTempView(source_view)
    sessions = []
    for _ in range(readers):
        session = _apply_session_options(args, spark.newSession())
        register_tpch_views(session, format_adapter)
        sessions.append(session)

    reads: list[list[OperationRecord]] = [[] for _ in range(readers)]
    commits: list[OperationRecord] = []
    readers_done = threading.Event()
    start_line = threading.Barrier(readers + int(writer) + 1)

    def read_worker(index: int) -> None:
        # Separate pools make the fair scheduler share cores between clients.
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", f"reader-{index}")
        start_line.wait()
        for pass_index in range(args.passes):
            shift = (index + pass_index) % len(args.queries)
            for query in args.queries[shift:] + args.queries[:shift]:
                reads[index].append(
                    _concurrent_query(
                        args,
                        sessions[index],
                        format_adapter,
                        experiment=experiment,
                        query=query,
                        repetition=first_read + index * args.passes + pass_index,
                        warmup=False,
                    )
                )

    def write_worker() -> None:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", "writer")
        start_line.wait()
        while not readers_done.is_set() if readers else len(commits) < _WRITER_ALONE_COMMITS:
            record = merge_record(number=len(commits) + 1)
            start = time.perf_counter_ns()
            try:
                format_adapter.merge(spark, "lineitem", source_view)
            except Exception as exc:  # noqa: BLE001 - a failed commit is a result here
                record.finish(status="failed", error=f"{type(exc).__name__}: {exc}")
                commits.append(record)
                return
            record.wall_time_ms = (time.perf_counter_ns() - start) / 1_000_000
            record.rows_changed = rows_changed
            record.rows_per_second = rows_changed / (record.wall_time_ms / 1000)
            if readers and readers_done.is_set():
                # The last commit ran partly without readers; keep it apart.
                record.operation = "merge-partial-overlap"
            record.finish()
            commits.append(record)

    read_threads = [
        threading.Thread(target=read_worker, args=(index,), daemon=True)
        for index in range(readers)
    ]
    write_thread = threading.Thread(target=write_worker, daemon=True) if writer else None
    window = _base_record(
        args,
        "concurrent-window",
        format_adapter.name,
        experiment=experiment,
        repetition=repetition,
        random_seed=args.seed,
        environment=spark_environment(spark),
    )
    measurement = OperationMeasurement(spark, cursor)
    with measurement:
        for thread in [*read_threads, *([write_thread] if write_thread else [])]:
            thread.start()
        measurement.open_event_window()
        start = time.perf_counter_ns()
        start_line.wait()
        for thread in read_threads:
            thread.join()
        read_ms = (time.perf_counter_ns() - start) / 1_000_000
        readers_done.set()
        if write_thread is not None:
            write_thread.join()
        window.wall_time_ms = (
            read_ms if readers else (time.perf_counter_ns() - start) / 1_000_000
        )
        measurement.close_event_window()
    _release_session_resources(format_adapter, spark)

    measured = [record for worker in reads for record in worker]
    _mark_inconsistent_reads(records + measured)
    good_reads = sum(record.status == "success" for record in measured)
    expected_reads = reads_per_driver * len(args.queries)
    checks: dict[str, Any] = {
        "readers": readers,
        "writers": int(writer),
        "queries_expected": expected_reads,
        "queries_succeeded": good_reads,
        "queries_per_hour": (
            good_reads / (window.wall_time_ms / 3_600_000) if readers else None
        ),
        "commits_succeeded": sum(record.status == "success" for record in commits),
        "commits_failed": sum(record.status != "success" for record in commits),
        "passed": good_reads == expected_reads
        and all(record.status == "success" for record in commits),
    }
    if writer:
        after = format_adapter.read(spark, "lineitem")
        checks["table"] = _single_table_mutation_checks(
            operation="merge",
            table="lineitem",
            before_count=row_count,
            after_count=after.count(),
            expected_changed=rows_changed,
            distinct_keys=after.select(*PRIMARY_KEYS["lineitem"]).distinct().count(),
        )
        checks["passed"] = checks["passed"] and checks["table"]["passed"]
        _release_session_resources(format_adapter, spark)
    window.correctness_checks = checks
    if checks["passed"]:
        window.finish()
    else:
        window.finish(
            status="invalid", error="A concurrent read, commit, or final table check failed"
        )
    measurement.attach(window)
    for record in [*records, *measured, *commits]:
        attach_operation_metrics(record, spark_note=_CONCURRENT_ATTRIBUTION)
    return [*records, *measured, *commits, window]


def _concurrency_experiment(args: argparse.Namespace) -> int:
    options = {"spark.scheduler.mode": "FAIR"}
    if "iceberg" in args.formats:
        # A cached table would keep serving the version from before the commits.
        catalog = configuration().storage.iceberg_catalog
        options[f"spark.sql.catalog.{catalog}.cache-enabled"] = "false"
    spark = _spark(args, f"secchibench-{args.name}-{args.run_id}", options)
    store = _store(args)
    cursor = new_event_cursor(spark)
    failures = 0
    start = getattr(args, "repetition_number", None) or 1
    try:
        for repetition in range(start, start + args.repetitions):
            for table_format in args.formats:
                format_adapter = _format_adapter(args, table_format)
                for readers, writer in concurrency_levels(args.readers):
                    for record in _concurrency_level(
                        args,
                        spark,
                        format_adapter,
                        cursor,
                        readers=readers,
                        writer=writer,
                        repetition=repetition,
                    ):
                        failures += record.status not in ("success", "unsupported")
                        store.append(record)
        return 1 if failures else 0
    finally:
        spark.stop()


def _repetition_labels(args: argparse.Namespace) -> list[tuple[int, bool]]:
    """Return the (repetition, warmup) label of each pass in this driver."""
    start = getattr(args, "repetition_number", None)
    if start is not None and args.repetitions != 1:
        raise ValueError("--repetition-number requires --repetitions 1")
    offset = (start or 1) - 1
    warmups = [(offset * args.warmups + index + 1, True) for index in range(args.warmups)]
    return warmups + [(offset + index + 1, False) for index in range(args.repetitions)]


def analytical_experiment(args: argparse.Namespace) -> int:
    file_counts = (
        parse_file_count_list(args.file_counts)
        if args.name == "metadata-planning"
        else ()
    )
    spark = _spark(args, f"secchibench-{args.name}-{args.run_id}")
    store = _store(args)
    failures = 0
    cursor = new_event_cursor(spark)
    try:
        if args.name == "metadata-planning":
            return _metadata_planning_experiment(
                args, spark, store, cursor, file_counts
            )
        for table_format in args.formats:
            format_adapter = _format_adapter(args, table_format)
            read_modes = (
                ("snapshot", "read-optimized")
                if args.name == "query-mode"
                else ("snapshot",)
            )
            for read_mode in read_modes:
                if read_mode == "read-optimized" and not format_adapter.supports_read_optimized:
                    # Record the gap rather than skipping silently: the
                    # cross-format gate reads an absent format as a missing
                    # hash, which is indistinguishable from a mismatch.
                    for repetition, warmup in _repetition_labels(args):
                        record = _base_record(
                            args,
                            "query",
                            table_format,
                            table="lineitem",
                            experiment=args.name,
                            workload_id=f"query-mode-{read_mode}",
                            repetition=repetition,
                            warmup=warmup,
                            cache_state="warm",
                            read_mode=read_mode,
                        )
                        record.finish(
                            status="unsupported",
                            error=(
                                f"{table_format} has no read-optimized query mode; "
                                "it is a merge-on-read concept"
                            ),
                        )
                        store.append(record)
                    continue
                lineitem = format_adapter.read(spark, "lineitem", read_mode=read_mode)
                for repetition, warmup in _repetition_labels(args):
                    if args.name == "selectivity":
                        fractions = parse_fraction_list(args.fractions)
                        for fraction in fractions:
                            threshold = max(1, int(fraction * 1_000_000))
                            frame = lineitem.where(
                                f"pmod(xxhash64(l_orderkey, l_linenumber), 1000000) "
                                f"< {threshold}"
                            ).select("l_orderkey", "l_linenumber", "l_extendedprice")
                            record = _direct_frame_record(
                                args,
                                spark,
                                store,
                                table_format,
                                frame,
                                experiment=args.name,
                                workload_id=f"selectivity-{fraction:g}",
                                repetition=repetition,
                                warmup=warmup,
                                selectivity_requested=fraction,
                                projected_columns=[
                                    "l_orderkey",
                                    "l_linenumber",
                                    "l_extendedprice",
                                ],
                                read_mode=read_mode,
                                cursor=cursor,
                            )
                            if record.status != "success":
                                failures += 1
                    elif args.name == "projection":
                        projections = {
                            "narrow": ["l_orderkey", "l_extendedprice"],
                            "medium": [
                                "l_orderkey",
                                "l_partkey",
                                "l_suppkey",
                                "l_quantity",
                                "l_extendedprice",
                                "l_discount",
                            ],
                            "wide": lineitem.columns,
                        }
                        for name, columns in projections.items():
                            record = _direct_frame_record(
                                args,
                                spark,
                                store,
                                table_format,
                                lineitem.select(*columns),
                                experiment=args.name,
                                workload_id=f"projection-{name}",
                                repetition=repetition,
                                warmup=warmup,
                                projected_columns=columns,
                                read_mode=read_mode,
                                cursor=cursor,
                            )
                            if record.status != "success":
                                failures += 1
                    else:
                        frame = lineitem.where("l_shipdate >= DATE '1998-01-01'").select(
                            "l_orderkey", "l_linenumber", "l_extendedprice"
                        )
                        record = _direct_frame_record(
                            args,
                            spark,
                            store,
                            table_format,
                            frame,
                            experiment=args.name,
                            workload_id=f"query-mode-{read_mode}",
                            repetition=repetition,
                            warmup=warmup,
                            read_mode=read_mode,
                            cursor=cursor,
                        )
                        if record.status != "success":
                            failures += 1
        return 1 if failures else 0
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    actions = {
        "load": load_action,
        "validate": validate_action,
        "query": query_action,
        "storage": storage_action,
        "mutate": mutate_action,
        "compact": lambda value: maintenance_action(value, "compact"),
        "expire": lambda value: maintenance_action(value, "expire"),
        "experiment": experiment_action,
    }
    try:
        return actions[args.action](args)
    except (ValueError, RuntimeError) as exc:
        print(json.dumps({"status": "failed", "error": f"{type(exc).__name__}: {exc}"}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
