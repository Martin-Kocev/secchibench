"""Per-operation Spark execution metrics parsed from Spark event logs.

Spark writes one JSON event per line to ``spark.eventLog.dir`` (here
``file:///opt/spark/events``). Each benchmark operation runs one or more Spark
jobs inside the current application's log, so this module aggregates only the
events attributable to a single operation and leaves every unobserved metric
as ``None`` — never zero — per ``docs/METRICS.md``.

Field mapping (Spark 3.5 ``JsonProtocol`` names, with compact variants):

- ``spark_task_count`` — ``SparkListenerTaskEnd`` events in the window.
- ``spark_stage_count`` — ``SparkListenerStageCompleted`` events.
- ``executor_cpu_time_ms`` — sum of task ``Executor CPU Time`` (ns) / 1e6.
- ``shuffle_read_bytes`` — sum of ``Total Bytes Read`` (or remote + local +
  disk components when the total is absent).
- ``shuffle_write_bytes`` — sum of shuffle ``Bytes Written``.
- ``spill_bytes`` — memory + disk bytes spilled.
- ``gc_time_ms`` — sum of ``JVM GC Time`` (already milliseconds).
- ``failed_tasks`` / ``task_retries`` — non-``Success`` reasons and attempts > 0.
- ``bytes_scanned`` — sum of task ``Input Metrics`` / ``Bytes Read``.
- ``files_scanned`` / ``partitions_scanned`` — best effort from FileSourceScan
  accumulables when a Spark build emits them (Spark 3.5 does not, so the
  driver reads executed-plan scan-leaf metrics instead; see
  ``scan_leaf_metrics`` in ``spark_jobs/common.py``).

Attribution rules:

- Events are gated on the Spark application ID taken from
  ``SparkListenerApplicationStart``. Strict gating: when an application ID is
  requested, only events observed while that application is open are counted,
  so concatenated logs from two applications never mix.
- Within an application, ``SparkEventLogCursor`` restricts aggregation to
  newly completed jobs via a stage-to-job map built from ``JobStart`` events
  (``TaskEnd`` carries no job ID itself).
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_FILE_ACCUMULABLES = frozenset({"numberoffiles", "numfiles"})
_PARTITION_ACCUMULABLES = frozenset({"numberofpartitions", "numpartitions"})


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _as_int(value: Any) -> int | None:
    number = _as_float(value)
    if number is None or number < 0:
        return None
    if float(int(number)) != number:
        return None
    return int(number)


def _section(metrics: Mapping[str, Any], *names: str) -> Mapping[str, Any] | None:
    for name in names:
        candidate = metrics.get(name)
        if isinstance(candidate, Mapping):
            return candidate
    return None


def _metric_number(metrics: Mapping[str, Any], *names: str) -> float | None:
    for name in names:
        if name in metrics:
            number = _as_float(metrics[name])
            if number is not None:
                return number
    return None


def _normalized(name: Any) -> str:
    return str(name).lower().replace(" ", "").replace("_", "")


@dataclass
class SparkExecutionMetrics:
    """Aggregated execution metrics; every field stays None when unobserved."""

    application_id: str | None = None
    jobs_observed: int = 0
    spark_task_count: int | None = None
    spark_stage_count: int | None = None
    executor_cpu_time_ms: float | None = None
    shuffle_read_bytes: int | None = None
    shuffle_write_bytes: int | None = None
    spill_bytes: int | None = None
    gc_time_ms: float | None = None
    bytes_scanned: int | None = None
    files_scanned: int | None = None
    partitions_scanned: int | None = None
    failed_tasks: int | None = None
    task_retries: int | None = None


def parse_event_log_lines(
    lines: Iterable[str],
    application_id: str | None,
    *,
    only_job_ids: set[int] | None = None,
    assume_app_open: bool = False,
) -> SparkExecutionMetrics:
    """Aggregate one operation window from raw event-log lines.

    ``application_id`` gates attribution; ``None`` aggregates every
    application in the stream. ``only_job_ids`` further restricts stage and
    task events to those jobs (used by :class:`SparkEventLogCursor`).
    ``assume_app_open`` attributes pre-``ApplicationStart`` lines to the
    requested application. The cursor sets it because its files are already
    application-scoped by filename and it verifies the application identity
    separately; without it, a window starting mid-stream (offsets past the
    ``ApplicationStart``) would silently match nothing. Malformed lines are
    skipped, never fatal.
    """
    metrics = SparkExecutionMetrics(application_id=application_id)
    current_app: str | None = application_id if assume_app_open else None
    stage_to_job: dict[int, int] = {}

    task_count = 0
    stage_count = 0
    failed = 0
    retries = 0
    cpu_ns = 0.0
    has_cpu = False
    gc_ms = 0.0
    has_gc = False
    shuffle_read = 0
    has_shuffle_read = False
    shuffle_write = 0
    has_shuffle_write = False
    spill = 0
    has_spill = False
    bytes_read = 0
    has_input = False
    files: int | None = None
    partitions: int | None = None

    for line in lines:
        text = line.strip() if isinstance(line, str) else ""
        if not text:
            continue
        try:
            event = json.loads(text)
        except (json.JSONDecodeError, ValueError):
            continue
        if not isinstance(event, dict):
            continue
        name = event.get("Event")
        if name == "SparkListenerApplicationStart":
            current_app = event.get("App ID")
            continue
        if name == "SparkListenerApplicationEnd":
            current_app = None
            continue
        if application_id is not None and current_app != application_id:
            continue

        if name == "SparkListenerJobStart":
            job_id = _as_int(event.get("Job ID"))
            if job_id is None:
                continue
            if only_job_ids is not None and job_id not in only_job_ids:
                continue
            stage_ids = event.get("Stage IDs")
            if isinstance(stage_ids, list):
                for stage_id in stage_ids:
                    parsed = _as_int(stage_id)
                    if parsed is not None:
                        stage_to_job[parsed] = job_id
            continue

        if name == "SparkListenerJobEnd":
            job_id = _as_int(event.get("Job ID"))
            if job_id is None:
                continue
            if only_job_ids is not None and job_id not in only_job_ids:
                continue
            metrics.jobs_observed += 1
            continue

        if name == "SparkListenerStageCompleted":
            info = event.get("Stage Info")
            stage_id = _as_int(info.get("Stage ID")) if isinstance(info, Mapping) else None
            if stage_id is None:
                continue
            job_id = stage_to_job.get(stage_id)
            if only_job_ids is not None and job_id not in only_job_ids:
                continue
            stage_count += 1
            continue

        if name != "SparkListenerTaskEnd":
            continue
        stage_id = _as_int(event.get("Stage ID"))
        job_id = stage_to_job.get(stage_id) if stage_id is not None else None
        if only_job_ids is not None and job_id not in only_job_ids:
            continue
        task_count += 1

        reason = event.get("Task End Reason")
        reason_name = reason.get("Reason") if isinstance(reason, Mapping) else None
        info = event.get("Task Info") if isinstance(event.get("Task Info"), Mapping) else {}
        assert isinstance(info, Mapping)
        if reason_name != "Success" or info.get("Failed") is True:
            failed += 1
        attempt = _as_int(info.get("Attempt"))
        if attempt is not None and attempt > 0:
            retries += 1

        task_metrics = event.get("Task Metrics")
        if not isinstance(task_metrics, Mapping):
            continue
        cpu = _metric_number(task_metrics, "Executor CPU Time", "executorCpuTime")
        if cpu is not None:
            cpu_ns += cpu
            has_cpu = True
        gc = _metric_number(task_metrics, "JVM GC Time", "jvmGcTime")
        if gc is not None:
            gc_ms += gc
            has_gc = True
        input_metrics = _section(task_metrics, "Input Metrics", "inputMetrics")
        if input_metrics is not None:
            has_input = True
            read = _metric_number(input_metrics, "Bytes Read", "bytesRead")
            if read is not None:
                bytes_read += int(read)
        read_metrics = _section(
            task_metrics, "Shuffle Read Metrics", "shuffleReadMetrics"
        )
        if read_metrics is not None:
            # Spark 3.5 emits no byte total here: Remote + Local Bytes Read.
            # "Remote Bytes Read To Disk" is a subset of the remote bytes
            # (spilled), never an addend.
            total = _metric_number(read_metrics, "Total Bytes Read", "totalBytesRead")
            if total is None:
                components = [
                    _metric_number(read_metrics, key)
                    for key in (
                        "Remote Bytes Read",
                        "remoteBytesRead",
                        "Local Bytes Read",
                        "localBytesRead",
                    )
                ]
                present = [value for value in components if value is not None]
                total = sum(present) if present else None
            if total is not None:
                shuffle_read += int(total)
                has_shuffle_read = True
        write_metrics = _section(
            task_metrics, "Shuffle Write Metrics", "shuffleWriteMetrics"
        )
        if write_metrics is not None:
            written = _metric_number(
                write_metrics, "Shuffle Bytes Written", "Bytes Written", "bytesWritten"
            )
            if written is not None:
                shuffle_write += int(written)
                has_shuffle_write = True
        memory_spill = _metric_number(
            task_metrics, "Memory Bytes Spilled", "memoryBytesSpilled"
        )
        disk_spill = _metric_number(task_metrics, "Disk Bytes Spilled", "diskBytesSpilled")
        if memory_spill is not None or disk_spill is not None:
            spill += int(memory_spill or 0) + int(disk_spill or 0)
            has_spill = True
        accumulables = task_metrics.get("Accumulables")
        if isinstance(accumulables, list):
            for accumulable in accumulables:
                if not isinstance(accumulable, Mapping):
                    continue
                key = _normalized(accumulable.get("Name", ""))
                update = accumulable.get("Update")
                value = _as_int(update if update is not None else accumulable.get("Value"))
                if value is None:
                    continue
                if key in _FILE_ACCUMULABLES:
                    files = value if files is None else max(files, value)
                elif key in _PARTITION_ACCUMULABLES:
                    partitions = value if partitions is None else max(partitions, value)

    if task_count:
        metrics.spark_task_count = task_count
        metrics.failed_tasks = failed
        metrics.task_retries = retries
    if stage_count:
        metrics.spark_stage_count = stage_count
    if has_cpu:
        metrics.executor_cpu_time_ms = cpu_ns / 1_000_000
    if has_gc:
        metrics.gc_time_ms = gc_ms
    if has_shuffle_read:
        metrics.shuffle_read_bytes = shuffle_read
    if has_shuffle_write:
        metrics.shuffle_write_bytes = shuffle_write
    if has_spill:
        metrics.spill_bytes = spill
    if has_input:
        metrics.bytes_scanned = bytes_read
    metrics.files_scanned = files
    metrics.partitions_scanned = partitions
    return metrics


@dataclass
class SparkEventLogCursor:
    """Incremental per-application reader attributing new jobs to operations.

    The cursor remembers byte offsets into the application's event-log files,
    so each :meth:`collect_delta` call aggregates only jobs completed since
    the previous call. Call it after the timed region — never inside it — and
    retry briefly: the event-log listener flushes asynchronously.
    """

    event_dir: str | Path
    application_id: str
    offsets: dict[str, int] = field(default_factory=dict)
    files_seen: list[str] = field(default_factory=list)
    identity_checked: bool = False

    def _candidate_files(self) -> list[Path]:
        root = Path(self.event_dir)
        if not root.is_dir():
            return []
        return sorted(
            path
            for path in root.glob(f"{self.application_id}*")
            if path.is_file() and not path.name.endswith((".tmp", ".crc"))
        )

    @staticmethod
    def _offset_key(path: Path) -> str:
        # Spark drops the ".inprogress" suffix when the application ends. Key
        # offsets without it so a rename never re-reads (double-counts) bytes.
        return path.name.removesuffix(".inprogress")

    def _read_new_lines(self) -> tuple[list[str], dict[str, Any]]:
        lines: list[str] = []
        files: list[str] = []
        undecodable = 0
        for path in self._candidate_files():
            key = self._offset_key(path)
            offset = self.offsets.get(key, 0)
            try:
                raw = path.read_bytes()
            except OSError:
                continue
            files.append(path.name)
            chunk = raw[offset:]
            if not chunk:
                continue
            try:
                text = chunk.decode("utf-8")
            except UnicodeDecodeError:
                undecodable += 1
                continue
            lines.extend(text.splitlines())
            self.offsets[key] = len(raw)
        if files:
            self.files_seen = sorted(set(self.files_seen) | set(files))
        return lines, {"files": files, "undecodable_files": undecodable}

    def _check_app_identity(self) -> str | None:
        """Verify once that the globbed files belong to this application.

        The filename glob is already application-scoped, but a stale or
        colliding file must never attribute another application's jobs here.
        Returns an error note, or None when the identity is confirmed (or no
        ``ApplicationStart`` has been written yet, in which case the check
        runs again on the next call).
        """
        if self.identity_checked:
            return None
        for path in self._candidate_files():
            try:
                head = path.read_bytes()[:65536].decode("utf-8", errors="replace")
            except OSError:
                continue
            for line in head.splitlines():
                try:
                    event = json.loads(line)
                except (json.JSONDecodeError, ValueError):
                    continue
                if isinstance(event, dict) and event.get("Event") == (
                    "SparkListenerApplicationStart"
                ):
                    found = event.get("App ID")
                    if found == self.application_id:
                        self.identity_checked = True
                        return None
                    return (
                        f"Event log belongs to application {found!r}, not "
                        f"{self.application_id!r}; metrics stay null."
                    )
        return None

    def mark(self) -> None:
        """Snapshot current log sizes so earlier jobs are excluded next time.

        Opens an explicit event-log window: jobs completing before this call
        never enter a later :meth:`collect_delta`. Call sites must place the
        mark at the same point where the `perf_counter` timing region opens
        (see `OperationMeasurement.open_event_window`); the window, not the
        context-manager boundary, defines "the operation".
        """
        for path in self._candidate_files():
            try:
                self.offsets[self._offset_key(path)] = path.stat().st_size
            except OSError:
                continue

    def collect_delta(
        self, *, timeout_s: float = 10.0, poll_s: float = 0.5, expect_jobs: bool = True
    ) -> tuple[SparkExecutionMetrics, dict[str, Any]]:
        """Parse newly completed jobs, waiting briefly for log flush.

        ``expect_jobs`` must be true for operations that run Spark actions
        (query, load, mutate, maintenance, validation reads): the cursor then
        waits the full timeout for the first new JobEnd instead of stopping
        early on a still-unflushed log. Operations that run no Spark jobs
        (storage inventory) pass false and return after one pass.
        """
        aggregated = SparkExecutionMetrics(application_id=self.application_id)
        note: dict[str, Any] = {
            "method": "Spark event-log delta parse after the timed region",
            "event_log_dir": str(self.event_dir),
            "application_id": self.application_id,
            "source": "spark.eventLog.dir",
        }
        deadline = time.monotonic() + max(0.0, timeout_s)
        stable_polls = 0
        last_line_count = -1
        pending: list[str] = []
        identity_error = self._check_app_identity()
        if identity_error is not None:
            note["limitation"] = identity_error
            note["files"] = self.files_seen
            note["jobs_observed"] = 0
            return aggregated, note
        while True:
            new_lines, read_note = self._read_new_lines()
            pending.extend(new_lines)
            parsed = parse_event_log_lines(
                pending, self.application_id, assume_app_open=True
            )
            saw_jobs = bool(parsed.spark_task_count or parsed.jobs_observed)
            if saw_jobs:
                if len(pending) == last_line_count:
                    stable_polls += 1
                    if stable_polls >= 2:
                        aggregated = parsed
                        break
                else:
                    stable_polls = 0
                last_line_count = len(pending)
            if read_note["undecodable_files"]:
                note["undecodable_files"] = read_note["undecodable_files"]
                note["limitation"] = (
                    "One or more event-log files are not line-delimited JSON "
                    "(e.g. codec-compressed); metrics that depend on them stay null."
                )
                break
            if time.monotonic() >= deadline:
                aggregated = parsed
                if not saw_jobs:
                    note["limitation"] = (
                        "No new Spark jobs appeared in the event log within "
                        f"{timeout_s:g}s; "
                        + (
                            "the operation was expected to run Spark jobs, so "
                            "this is log-flush lag or loss. Metrics stay null."
                            if expect_jobs
                            else "the operation ran no Spark jobs. Metrics stay null."
                        )
                    )
                break
            if not saw_jobs and not expect_jobs:
                aggregated = parsed
                break
            time.sleep(poll_s)
        note["files"] = self.files_seen
        note["jobs_observed"] = aggregated.jobs_observed
        return aggregated, note
