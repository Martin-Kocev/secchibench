"""Raw benchmark record schema."""

from __future__ import annotations

import dataclasses
import datetime as dt
import uuid
from typing import Any

from secchibench.config import PROFILES

STATUSES = ("success", "failed", "unsupported", "invalid")


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


@dataclasses.dataclass
class OperationRecord:
    schema_version: int
    run_id: str
    timestamp_utc: str
    operation_id: str
    operation: str
    profile: str
    publication_eligible: bool
    scale_factor: float
    status: str
    valid: bool
    format: str | None = None
    table: str | None = None
    query_id: str | None = None
    workload_id: str | None = None
    experiment: str | None = None
    baseline_state: str | None = None
    repetition: int | None = None
    warmup: bool = False
    cache_state: str | None = None
    cache_procedure: str | None = None
    cache_procedure_verified: bool = False
    random_seed: int | None = None
    compression: str | None = None
    partitioning: str | None = None
    target_file_size_mb: int | None = None
    requested_file_count: int | None = None
    achieved_file_count: int | None = None
    table_mode: str | None = None
    read_mode: str | None = None
    start_time_utc: str | None = None
    end_time_utc: str | None = None
    wall_time_ms: float | None = None
    planning_time_ms: float | None = None
    execution_time_ms: float | None = None
    commit_time_ms: float | None = None
    rows_returned: int | None = None
    rows_written: int | None = None
    rows_changed: int | None = None
    rows_per_second: float | None = None
    logical_bytes: int | None = None
    physical_bytes: int | None = None
    bytes_scanned: int | None = None
    files_scanned: int | None = None
    partitions_scanned: int | None = None
    files_written: int | None = None
    average_file_size_bytes: float | None = None
    min_file_size_bytes: int | None = None
    p50_file_size_bytes: float | None = None
    p90_file_size_bytes: float | None = None
    p95_file_size_bytes: float | None = None
    max_file_size_bytes: int | None = None
    small_file_count: int | None = None
    metadata_bytes: int | None = None
    data_bytes: int | None = None
    stale_bytes: int | None = None
    compression_ratio: float | None = None
    metadata_percent: float | None = None
    write_amplification: float | None = None
    selectivity_requested: float | None = None
    selectivity_actual: float | None = None
    projected_columns: list[str] | None = None
    result_hash: str | None = None
    result_hash_algorithm: str | None = None
    spark_task_count: int | None = None
    spark_stage_count: int | None = None
    executor_cpu_time_ms: float | None = None
    shuffle_read_bytes: int | None = None
    shuffle_write_bytes: int | None = None
    spill_bytes: int | None = None
    gc_time_ms: float | None = None
    failed_tasks: int | None = None
    task_retries: int | None = None
    avg_cpu_percent: float | None = None
    peak_cpu_percent: float | None = None
    avg_memory_bytes: int | None = None
    peak_memory_bytes: int | None = None
    disk_read_bytes: int | None = None
    disk_write_bytes: int | None = None
    network_receive_bytes: int | None = None
    network_transmit_bytes: int | None = None
    oom_events: int | None = None
    thermal_throttling_observed: bool | None = None
    correctness_checks: dict[str, Any] | None = None
    spark_config: dict[str, str] | None = None
    format_config: dict[str, str] | None = None
    environment: dict[str, Any] | None = None
    instrumentation: dict[str, Any] | None = None
    error: str | None = None

    @classmethod
    def create(
        cls,
        *,
        run_id: str,
        operation: str,
        profile: str,
        publication_eligible: bool,
        scale_factor: float,
        **values: Any,
    ) -> OperationRecord:
        now = utc_now()
        return cls(
            schema_version=1,
            run_id=run_id,
            timestamp_utc=now,
            operation_id=str(uuid.uuid4()),
            operation=operation,
            profile=profile,
            publication_eligible=publication_eligible,
            scale_factor=scale_factor,
            status="success",
            valid=True,
            start_time_utc=now,
            **values,
        )

    def finish(self, *, status: str = "success", error: str | None = None) -> None:
        if status not in STATUSES:
            raise ValueError(f"Invalid status {status!r}")
        self.status = status
        self.valid = status == "success" and self.valid
        self.error = error
        self.end_time_utc = utc_now()

    def as_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def validate_record(record: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    required = (
        "schema_version",
        "run_id",
        "timestamp_utc",
        "operation_id",
        "operation",
        "profile",
        "publication_eligible",
        "scale_factor",
        "status",
        "valid",
    )
    for name in required:
        if name not in record:
            errors.append(f"missing required field: {name}")
    if record.get("schema_version") != 1:
        errors.append("schema_version must equal 1")
    if record.get("status") not in STATUSES:
        errors.append(f"status must be one of {STATUSES}")
    if record.get("profile") not in PROFILES:
        errors.append(f"profile must be one of {', '.join(PROFILES)}")
    if not isinstance(record.get("publication_eligible"), bool):
        errors.append("publication_eligible must be boolean")
    scale = record.get("scale_factor")
    if not isinstance(scale, (int, float)) or isinstance(scale, bool) or scale <= 0:
        errors.append("scale_factor must be positive")
    if record.get("status") != "success" and not record.get("error"):
        errors.append("non-success records must include error")
    for field_name in (
        "wall_time_ms",
        "planning_time_ms",
        "execution_time_ms",
        "commit_time_ms",
    ):
        value = record.get(field_name)
        if value is not None and (
            not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0
        ):
            errors.append(f"{field_name} must be a non-negative number or null")
    for field_name in ("requested_file_count", "achieved_file_count"):
        value = record.get(field_name)
        if value is not None and (
            not isinstance(value, int) or isinstance(value, bool) or value <= 0
        ):
            errors.append(f"{field_name} must be a positive integer or null")
    return errors
