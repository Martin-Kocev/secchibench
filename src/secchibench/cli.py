"""Cross-platform command interface for the lakehouse benchmark."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

from secchibench import __version__
from secchibench.analysis import analyze_run
from secchibench.config import (
    CACHE_STATES,
    FORMATS,
    TABLE_MODES,
    AppConfig,
    ConfigError,
    load_config,
    load_toml_table,
)
from secchibench.experiments import (
    COLD_QUERY_SUBSET,
    EXPERIMENTS,
    ROTATED_EXPERIMENTS,
    dedicated_cold_schedule,
    parse_file_count_list,
    parse_reader_count_list,
    rotated_order,
)
from secchibench.lifecycle import (
    COLD_CACHE_HOST_PROCEDURE_ENV,
    SafetyError,
    health,
    reset_local_paths,
    restart_for_cold_cache,
    run_driver,
    start,
    stop,
)
from secchibench.models import OperationRecord
from secchibench.process import CommandError, run
from secchibench.results import ResultStore, environment_metadata, read_jsonl


def _format_csv(value: str) -> list[str]:
    values = [item.strip() for item in value.split(",") if item.strip()]
    if values == ["all"]:
        return list(FORMATS)
    invalid = sorted(set(values) - set(FORMATS))
    if not values or invalid:
        raise argparse.ArgumentTypeError(
            "formats must be 'all' or comma-separated values from " + ", ".join(FORMATS)
        )
    return values


def _query_csv(value: str) -> list[int]:
    try:
        queries = [int(item.strip()) for item in value.split(",") if item.strip()]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("queries must be comma-separated integers") from exc
    if not queries or any(query < 1 or query > 22 for query in queries):
        raise argparse.ArgumentTypeError("queries must be between 1 and 22")
    return queries


def _positive_float(value: str) -> float:
    result = float(value)
    if result <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def _positive_int(value: str) -> int:
    result = int(value)
    if result <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def _nonnegative_int(value: str) -> int:
    result = int(value)
    if result < 0:
        raise argparse.ArgumentTypeError("must be non-negative")
    return result


def _run_id() -> str:
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"run-{timestamp}-{os.urandom(3).hex()}"


def _add_run_identity(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--run-id", default=None, help="Unique immutable run identifier")
    parser.add_argument(
        "--output-dir",
        type=Path,
        help="Results root within the project (default: configured results directory)",
    )


def _add_benchmark_options(
    parser: argparse.ArgumentParser, *, include_queries: bool = False
) -> None:
    parser.add_argument("--format", dest="formats", type=_format_csv, default=None)
    parser.add_argument("--scale-factor", type=_positive_float, default=1.0)
    if include_queries:
        parser.add_argument("--queries", type=_query_csv, default=None)
        parser.add_argument("--repetitions", type=_positive_int, default=None)
        parser.add_argument("--warmups", type=int, default=None)
        parser.add_argument("--cache-state", choices=CACHE_STATES, default=None)
    parser.add_argument("--compression", default=None)
    parser.add_argument("--partitioning", default=None)
    parser.add_argument("--target-file-size-mb", type=_positive_int, default=None)
    parser.add_argument("--table-mode", choices=TABLE_MODES, default=None)
    parser.add_argument("--spark-shuffle-partitions", type=_positive_int)
    parser.add_argument(
        "--adaptive-query-execution",
        action=argparse.BooleanOptionalAction,
        default=None,
    )
    parser.add_argument(
        "--vectorized-reads",
        action=argparse.BooleanOptionalAction,
        default=None,
    )
    parser.add_argument(
        "--ansi-mode",
        action=argparse.BooleanOptionalAction,
        default=None,
    )
    parser.add_argument("--seed", type=int, default=None)
    _add_run_identity(parser)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="secchibench",
        description="Reproducible Spark/MinIO open-table-format benchmark",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--config", type=Path, default=Path("config/default.toml"))
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("start", help="Start services and wait for health checks")
    subparsers.add_parser("stop", help="Stop services without deleting persistent data")
    subparsers.add_parser("health", help="Check service state and health")
    subparsers.add_parser("versions", help="Print resolved host and container versions")

    generate = subparsers.add_parser("generate", help="Generate immutable TPC-H source data")
    generate.add_argument("--scale-factor", type=_positive_float, default=1.0)
    generate.add_argument(
        "--seed",
        type=int,
        choices=(1,),
        default=None,
        help="Canonical dbgen seed-stream identifier (fixed at 1)",
    )
    generate.add_argument("--refresh-sets", type=int, default=0)
    generate.add_argument("--overwrite", action="store_true")

    load = subparsers.add_parser("load", help="Bulk-load one or all table formats")
    _add_benchmark_options(load)
    load.add_argument("--overwrite", action="store_true")

    validate = subparsers.add_parser(
        "validate", help="Validate source equivalence, schemas, keys, and aggregate hashes"
    )
    _add_benchmark_options(validate)

    query = subparsers.add_parser("query", help="Run TPC-H queries with correctness gates")
    _add_benchmark_options(query, include_queries=True)
    query.add_argument("--experiment", default="baseline")
    query.add_argument(
        "--read-mode", choices=("snapshot", "read-optimized"), default="snapshot"
    )

    smoke = subparsers.add_parser(
        "smoke", help="Generate SF data, load all formats, validate, query, and summarize"
    )
    _add_benchmark_options(smoke, include_queries=True)
    smoke.add_argument("--overwrite-data", action="store_true")

    experiment = subparsers.add_parser("experiment", help="Run an experiment family")
    _add_benchmark_options(experiment, include_queries=True)
    experiment.add_argument(
        "--name",
        choices=tuple(item for item in EXPERIMENTS if item not in ("baseline", "bulk-load", "mutations")),
        required=True,
    )
    experiment.add_argument("--steps", type=_positive_int, default=5)
    experiment.add_argument("--fractions", default="1,0.1,0.01,0.001,0.0001")
    experiment.add_argument(
        "--file-counts",
        type=parse_file_count_list,
        default=(2, 8, 32),
        help=(
            "positive physical data-file targets; metadata-planning replaces the "
            "lineitem baseline sequentially, one variant at a time"
        ),
    )
    experiment.add_argument("--compact-after-step", type=int)
    experiment.add_argument(
        "--readers",
        type=parse_reader_count_list,
        default=(0, 1, 2, 4),
        help="concurrency only: numbers of parallel readers; 0 is a writer on its own",
    )
    experiment.add_argument(
        "--passes",
        type=_positive_int,
        default=3,
        help="concurrency only: times each reader runs the selected queries",
    )

    sweep = subparsers.add_parser("sweep", help="Run a one-knob-at-a-time sensitivity sweep")
    _add_benchmark_options(sweep, include_queries=True)
    sweep.add_argument("--knob", required=True)
    sweep.add_argument(
        "--values", help="Comma-separated override values; defaults to config/sweeps.toml"
    )

    storage = subparsers.add_parser("storage", help="Collect physical and metadata statistics")
    _add_benchmark_options(storage)
    storage.add_argument("--small-file-threshold-mb", type=_positive_int, default=16)
    storage.add_argument("--phase", default="at-rest")

    mutate = subparsers.add_parser(
        "mutate", help="Apply MERGE, UPDATE, DELETE, insert refresh, or delete refresh"
    )
    _add_benchmark_options(mutate)
    mutate.add_argument(
        "--operation",
        choices=("merge", "update", "delete", "insert", "rf1", "rf2"),
        required=True,
    )
    mutate.add_argument("--table", default="lineitem")
    mutate.add_argument("--fraction", type=_positive_float, default=0.001)
    mutate.add_argument("--batch-number", type=_positive_int, default=1)
    mutate.add_argument("--experiment", default="mutations")

    compact = subparsers.add_parser("compact", help="Run native compaction/optimization")
    _add_benchmark_options(compact)
    compact.add_argument("--table", default="lineitem")

    expire = subparsers.add_parser(
        "expire", help="Expire snapshots or vacuum files under safe retention rules"
    )
    _add_benchmark_options(expire)
    expire.add_argument("--table", default="lineitem")
    expire.add_argument("--retention-hours", type=_nonnegative_int, default=168)

    analyze = subparsers.add_parser("analyze", help="Validate and summarize an existing run")
    analyze.add_argument("--run-id", required=True)
    analyze.add_argument("--output-dir", type=Path)
    analyze.add_argument("--expected-repetitions", type=_positive_int)
    analyze.add_argument("--plots", action=argparse.BooleanOptionalAction, default=True)

    reset = subparsers.add_parser("reset", help="Safely remove generated results and optionally data")
    reset.add_argument("--include-data", action="store_true")
    reset.add_argument("--confirm", required=True)
    return parser


def _container_config_path(config: AppConfig) -> str:
    """Map the host config file to its path inside the driver container.

    The project root is mounted at /workspace, so the driver can load the
    same TOML the host used. Without this the driver falls back to
    `config/default.toml` and stamps every record it writes with
    `profile="development"` and `publication_eligible=false`, contradicting
    the run manifest.
    """
    source = Path(config.project.config_source).resolve()
    try:
        relative = source.relative_to(Path(config.project.root).resolve())
    except ValueError as exc:
        raise SafetyError(
            "--config must live inside the project root so the driver container can read it"
        ) from exc
    return f"/workspace/{relative.as_posix()}"


def _resolved(args: argparse.Namespace, config: AppConfig) -> dict[str, Any]:
    defaults = config.benchmark
    output = args.output_dir.resolve() if getattr(args, "output_dir", None) else config.project.results_dir
    try:
        relative_output = output.relative_to(config.project.root)
    except ValueError as exc:
        raise SafetyError("--output-dir must be inside the project root") from exc
    return {
        "run_id": getattr(args, "run_id", None) or _run_id(),
        "output_dir": output,
        "container_results_dir": f"/workspace/{relative_output.as_posix()}",
        "container_config": _container_config_path(config),
        "formats": getattr(args, "formats", None) or list(defaults.formats),
        "queries": getattr(args, "queries", None) or list(defaults.queries),
        "repetitions": getattr(args, "repetitions", None) or defaults.repetitions,
        "warmups": (
            defaults.warmups if getattr(args, "warmups", None) is None else args.warmups
        ),
        "cache_state": getattr(args, "cache_state", None) or defaults.cache_state,
        "seed": defaults.seed if getattr(args, "seed", None) is None else args.seed,
        "compression": getattr(args, "compression", None) or defaults.compression,
        "partitioning": getattr(args, "partitioning", None) or defaults.partitioning,
        "target_file_size_mb": (
            getattr(args, "target_file_size_mb", None) or defaults.target_file_size_mb
        ),
        "table_mode": getattr(args, "table_mode", None) or defaults.table_mode,
        "spark_shuffle_partitions": getattr(args, "spark_shuffle_partitions", None),
        "adaptive_query_execution": getattr(args, "adaptive_query_execution", None),
        "vectorized_reads": getattr(args, "vectorized_reads", None),
        "ansi_mode": getattr(args, "ansi_mode", None),
    }


def _driver_common(args: argparse.Namespace, resolved: dict[str, Any]) -> list[str]:
    arguments = [
        "--run-id",
        resolved["run_id"],
        "--scale-factor",
        str(args.scale_factor),
        "--formats",
        ",".join(resolved["formats"]),
        "--compression",
        resolved["compression"],
        "--partitioning",
        resolved["partitioning"],
        "--target-file-size-mb",
        str(resolved["target_file_size_mb"]),
        "--table-mode",
        resolved["table_mode"],
    ]
    if resolved["spark_shuffle_partitions"] is not None:
        arguments.extend(
            ("--spark-shuffle-partitions", str(resolved["spark_shuffle_partitions"]))
        )
    if resolved["adaptive_query_execution"] is not None:
        arguments.extend(
            (
                "--adaptive-query-execution",
                str(resolved["adaptive_query_execution"]).lower(),
            )
        )
    if resolved.get("ansi_mode") is not None:
        arguments.extend(("--ansi-mode", str(resolved["ansi_mode"]).lower()))
    if resolved["vectorized_reads"] is not None:
        arguments.extend(
            ("--vectorized-reads", str(resolved["vectorized_reads"]).lower())
        )
    return arguments


def _initialize_store(
    args: argparse.Namespace, config: AppConfig, resolved: dict[str, Any]
) -> ResultStore:
    store = ResultStore(resolved["output_dir"], resolved["run_id"])
    invocation = {
        "command": args.command,
        "arguments": {
            key: str(value) if isinstance(value, Path) else value
            for key, value in vars(args).items()
        },
        "resolved": {
            key: str(value) if isinstance(value, Path) else value
            for key, value in resolved.items()
        },
        "profile": config.project.profile,
        "publication_eligible": config.project.publication_profile,
        "environment": environment_metadata(config.project.root),
    }
    if not (store.run_dir / "manifest.json").exists():
        store.initialize(
            {
                **invocation,
                "measurement_label": (
                    "publication"
                    if config.project.publication_profile
                    else "development-only, not publication eligible"
                ),
            }
        )
    # The manifest is written once per run id, so a run id reused across
    # commands would otherwise record only its first invocation.
    store.record_invocation(invocation)
    return store


def _invoke_driver(
    config: AppConfig,
    resolved: dict[str, Any],
    arguments: list[str],
    *,
    table_format: str | None = None,
) -> int:
    environment = {"SECCHIBENCH_RESULTS_DIR": resolved["container_results_dir"]}
    # The driver loads its own config; without this it falls back to
    # config/default.toml and mislabels every record's profile.
    container_config = resolved.get("container_config")
    if container_config:
        environment["SECCHIBENCH_CONFIG"] = container_config
    if table_format:
        environment["SECCHIBENCH_FORMAT"] = table_format
    # Forward operator instrumentation overrides into the driver container;
    # compose passes only explicitly listed names, never the whole host env.
    for name in (
        "SECCHIBENCH_DISABLE_INSTRUMENTATION",
        "SECCHIBENCH_EVENT_LOG_DIR",
        "SECCHIBENCH_CADVISOR_URL",
        "SECCHIBENCH_RESOURCE_INTERVAL_S",
        COLD_CACHE_HOST_PROCEDURE_ENV,
    ):
        value = os.environ.get(name)
        if value is not None:
            environment[name] = value
    result = run_driver(
        config,
        "secchibench.spark_jobs.driver",
        arguments,
        environment=environment,
    )
    if result.output:
        print(result.output, end="" if result.output.endswith("\n") else "\n")
    return result.returncode


def _single_format(resolved: dict[str, Any], table_format: str) -> dict[str, Any]:
    return {**resolved, "formats": [table_format]}


def _invoke_each_format(
    config: AppConfig,
    resolved: dict[str, Any],
    argument_builder: Any,
) -> int:
    statuses: list[int] = []
    for table_format in resolved["formats"]:
        variant = _single_format(resolved, table_format)
        statuses.append(
            _invoke_driver(
                config,
                variant,
                argument_builder(variant),
                table_format=table_format,
            )
        )
    return max(statuses, default=0)


def _invoke_rotated_repetitions(
    config: AppConfig,
    resolved: dict[str, Any],
    argument_builder: Any,
) -> int:
    """Run one repetition per driver, rotating the format order between repetitions.

    A driver serves a single format because Delta and Hudi need incompatible
    catalogs. Running all repetitions of a format in one driver would therefore
    group the formats and confound them with slow drift such as heat. Each driver
    performs its own warm-up passes before the measured one.
    """
    statuses: list[int] = []
    for repetition in range(1, int(resolved["repetitions"]) + 1):
        for table_format in rotated_order(
            resolved["formats"], repetition - 1, resolved["seed"]
        ):
            variant = {
                **_single_format(resolved, table_format),
                "repetitions": 1,
                "repetition_number": repetition,
            }
            statuses.append(
                _invoke_driver(
                    config,
                    variant,
                    argument_builder(variant),
                    table_format=table_format,
                )
            )
    return max(statuses, default=0)


_INCREMENTAL_REFRESH_STEP = re.compile(r"^incremental-refresh-step-(\d+)$")
_MUTATION_OPERATIONS = {"merge", "update", "delete", "rf1", "rf2"}


def _incremental_refresh_step(experiment: object) -> int | None:
    match = _INCREMENTAL_REFRESH_STEP.fullmatch(str(experiment))
    return None if match is None else int(match.group(1))


def _mutation_sort_key(record: dict[str, Any]) -> tuple[str, str]:
    return (
        str(record.get("start_time_utc") or record.get("timestamp_utc") or ""),
        str(record.get("operation_id") or ""),
    )


def _mutation_outcomes_by_step(
    records: list[dict[str, Any]], formats: list[str]
) -> dict[tuple[str, int], dict[str, Any]]:
    outcomes: dict[tuple[str, int], dict[str, Any]] = {}
    legacy: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        table_format = record.get("format")
        if table_format not in formats or record.get("operation") not in _MUTATION_OPERATIONS:
            continue
        experiment = record.get("experiment")
        step = _incremental_refresh_step(experiment)
        if step is not None:
            outcomes.setdefault((str(table_format), step), record)
        elif experiment == "incremental-refresh":
            legacy.setdefault(str(table_format), []).append(record)

    # Older ledgers predate per-step experiment labels. Keep them readable by assigning its cumulative mutation records in timestamp
    # order; current runs use the explicit step labels above.
    for table_format, mutation_records in legacy.items():
        for step, record in enumerate(sorted(mutation_records, key=_mutation_sort_key), 1):
            outcomes.setdefault((table_format, step), record)
    return outcomes


def _mutation_comparison_scope(
    formats: list[str],
    step: int,
    outcomes: dict[tuple[str, int], dict[str, Any]],
) -> tuple[list[str], dict[str, dict[str, Any]]]:
    excluded: dict[str, dict[str, Any]] = {}
    for table_format in formats:
        for mutation_step in range(1, step + 1):
            mutation = outcomes.get((table_format, mutation_step))
            if mutation is None:
                excluded[table_format] = {
                    "first_excluded_step": mutation_step,
                    "status": "missing",
                    "reason": f"No mutation record for step {mutation_step}",
                }
                break
            status = str(mutation.get("status"))
            if status != "success" or mutation.get("valid") is False:
                reason = f"Mutation step {mutation_step} status={status}"
                if mutation.get("error"):
                    reason += f": {mutation['error']}"
                excluded[table_format] = {
                    "first_excluded_step": mutation_step,
                    "status": status,
                    "reason": reason,
                }
                break
    comparable = [table_format for table_format in formats if table_format not in excluded]
    return comparable, excluded


def _build_cross_format_query_gates(
    records: list[dict[str, Any]], formats: list[str]
) -> list[dict[str, Any]]:
    """Build query-equivalence payloads from all per-format operation records."""
    outcomes = _mutation_outcomes_by_step(records, formats)
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for record in records:
        if record.get("operation") != "query" or record.get("format") not in formats:
            continue
        key = (
            record.get("experiment"),
            record.get("query_id"),
            record.get("workload_id"),
            record.get("repetition"),
            record.get("warmup"),
            record.get("cache_state"),
            record.get("scale_factor"),
        )
        groups.setdefault(key, []).append(record)

    gates: list[dict[str, Any]] = []
    for key, query_records in groups.items():
        step = _incremental_refresh_step(key[0])
        if step is None:
            comparable = list(formats)
            excluded: dict[str, dict[str, Any]] = {}
            comparison_scope = "all_requested_formats"
        else:
            comparable, excluded = _mutation_comparison_scope(formats, step, outcomes)
            comparison_scope = "same_applied_mutation_sequence"
        hashes: dict[str, str] = {}
        # A format that records an operation as unsupported for this cell -- a
        # read mode it has no equivalent for, say -- is excluded with its
        # reason, exactly as an unsupported mutation excludes a format from the
        # comparisons that follow it. A format that records *nothing* is still a
        # failure: absence with no explanation is what a lost measurement looks
        # like.
        unsupported_here: dict[str, dict[str, Any]] = {}
        for record in query_records:
            table_format = str(record["format"])
            if table_format not in comparable:
                continue
            if record.get("status") == "unsupported":
                unsupported_here[table_format] = {
                    "status": "unsupported",
                    "reason": str(
                        record.get("error") or "recorded unsupported for this cell"
                    ),
                }
                continue
            if record.get("status") == "success" and record.get("result_hash"):
                hashes[table_format] = str(record["result_hash"])
        if unsupported_here:
            comparable = [item for item in comparable if item not in unsupported_here]
            excluded = {**excluded, **unsupported_here}
        comparison_performed = len(comparable) >= 2
        passed = (
            comparison_performed
            and set(hashes) == set(comparable)
            and len(set(hashes.values())) == 1
        )
        gates.append(
            {
                "experiment": key[0],
                "query_id": key[1],
                "workload_id": key[2],
                "repetition": key[3],
                "warmup": key[4],
                "cache_state": key[5],
                "scale_factor": key[6],
                "expected_formats": sorted(comparable),
                "requested_formats": sorted(formats),
                "excluded_formats": excluded,
                "hashes": hashes,
                "comparison_scope": comparison_scope,
                "comparison_performed": comparison_performed,
                "passed": passed,
                "error": (
                    None
                    if passed
                    else (
                        "Cross-format query comparison skipped: fewer than two comparable formats"
                        if not comparison_performed
                        else f"Cross-format query result mismatch or missing format: {hashes}"
                    )
                ),
            }
        )
    return gates


def _append_cross_format_query_gates(
    args: argparse.Namespace, config: AppConfig, resolved: dict[str, Any]
) -> int:
    if len(resolved["formats"]) < 2:
        return 0
    store = ResultStore(resolved["output_dir"], resolved["run_id"])
    records = read_jsonl(store.raw_dir / "operations.jsonl")
    comparisons = _build_cross_format_query_gates(records, resolved["formats"])
    failures = 0
    for comparison in comparisons:
        gate = OperationRecord.create(
            run_id=resolved["run_id"],
            operation="query-equivalence",
            profile=config.project.profile,
            publication_eligible=config.project.publication_profile,
            scale_factor=float(comparison["scale_factor"]),
            experiment=str(comparison["experiment"]),
            query_id=(
                None
                if comparison["query_id"] is None
                else str(comparison["query_id"])
            ),
            workload_id=(
                None
                if comparison["workload_id"] is None
                else str(comparison["workload_id"])
            ),
            repetition=int(comparison["repetition"]),
            warmup=bool(comparison["warmup"]),
            cache_state=str(comparison["cache_state"]),
            correctness_checks={
                "expected_formats": comparison["expected_formats"],
                "requested_formats": comparison["requested_formats"],
                "excluded_formats": comparison["excluded_formats"],
                "hashes": comparison["hashes"],
                "comparison_scope": comparison["comparison_scope"],
                "comparison_performed": comparison["comparison_performed"],
                "passed": comparison["passed"],
            },
        )
        if comparison["passed"]:
            gate.finish()
        elif not comparison["comparison_performed"]:
            gate.finish(status="unsupported", error=comparison["error"])
        else:
            failures += 1
            gate.finish(status="invalid", error=comparison["error"])
        store.append(gate)
    return 1 if failures else 0


def _append_cross_format_table_gate(
    args: argparse.Namespace, config: AppConfig, resolved: dict[str, Any]
) -> int:
    if len(resolved["formats"]) < 2:
        return 0
    store = ResultStore(resolved["output_dir"], resolved["run_id"])
    records = read_jsonl(store.raw_dir / "operations.jsonl")
    signatures: dict[str, Any] = {}
    for record in records:
        if record.get("operation") == "validation" and record.get("format") in resolved["formats"]:
            instrumentation = record.get("instrumentation")
            if isinstance(instrumentation, dict) and "table_signatures" in instrumentation:
                signatures[str(record["format"])] = instrumentation["table_signatures"]
    passed = (
        set(signatures) == set(resolved["formats"])
        and len({json.dumps(value, sort_keys=True) for value in signatures.values()}) == 1
    )
    gate = OperationRecord.create(
        run_id=resolved["run_id"],
        operation="table-equivalence",
        profile=config.project.profile,
        publication_eligible=config.project.publication_profile,
        scale_factor=float(args.scale_factor),
        correctness_checks={
            "expected_formats": resolved["formats"],
            "table_signatures": signatures,
            "passed": passed,
        },
    )
    if passed:
        gate.finish()
    else:
        gate.finish(status="invalid", error="Cross-format table signatures differ or are missing")
    store.append(gate)
    return 0 if passed else 1


def _run_load(args: argparse.Namespace, config: AppConfig, resolved: dict[str, Any]) -> int:
    def arguments(variant: dict[str, Any]) -> list[str]:
        value = ["load", *_driver_common(args, variant)]
        if args.overwrite:
            value.append("--overwrite")
        return value

    return _invoke_each_format(config, resolved, arguments)


def _run_query(args: argparse.Namespace, config: AppConfig, resolved: dict[str, Any]) -> int:
    def arguments(variant: dict[str, Any]) -> list[str]:
        values = [
            "query",
            *_driver_common(args, variant),
            "--queries",
            ",".join(str(query) for query in variant["queries"]),
            "--repetitions",
            str(variant["repetitions"]),
            "--warmups",
            str(variant["warmups"]),
            "--cache-state",
            variant["cache_state"],
            "--seed",
            str(variant["seed"]),
            "--experiment",
            args.experiment,
            "--read-mode",
            args.read_mode,
        ]
        if variant.get("repetition_number") is not None:
            values.extend(("--repetition-number", str(variant["repetition_number"])))
        return values

    if resolved["cache_state"] == "warm":
        status = _invoke_rotated_repetitions(config, resolved, arguments)
        return max(status, _append_cross_format_query_gates(args, config, resolved))
    return _run_query_with_cold_resets(args, config, resolved, arguments)


def _run_query_with_cold_resets(
    args: argparse.Namespace,
    config: AppConfig,
    resolved: dict[str, Any],
    argument_builder: Any,
) -> int:
    """Run warm queries and one-action, post-reset cold query drivers.

    `both` keeps a complete warm phase (no restarts, pure warm cells) and adds
    a dedicated cold phase for :data:`COLD_QUERY_SUBSET`.  Each cold spec gets
    one host reset, one fresh driver session, one query action, and no warmup;
    restart cost stays outside the driver's measured region.  A reset failure
    never raises: the driver still runs and the failure travels into the
    cold record's ``cache_procedure`` (verified ``False``) via the forwarded
    environment variable.
    """
    cold_schedule = dedicated_cold_schedule(
        experiment=args.experiment,
        formats=resolved["formats"],
        queries=resolved["queries"],
        repetitions=resolved["repetitions"],
        seed=resolved["seed"],
    )
    if not cold_schedule:
        selected = ", ".join(f"Q{query}" for query in COLD_QUERY_SUBSET)
        raise ValueError(
            f"cache_state={resolved['cache_state']!r} requires at least one dedicated cold query "
            f"({selected})"
        )
    phases = ("warm", "cold") if resolved["cache_state"] == "both" else ("cold",)
    status = 0
    os.environ.pop(COLD_CACHE_HOST_PROCEDURE_ENV, None)
    if "warm" in phases:
        warm_resolved = {**resolved, "cache_state": "warm"}
        status = max(
            status, _invoke_rotated_repetitions(config, warm_resolved, argument_builder)
        )
    if "cold" in phases:
        for spec in cold_schedule:
            reset = restart_for_cold_cache(config)
            print(
                json.dumps(
                    {
                        "event": "cold_cache_reset",
                        "format": spec.table_format,
                        "query": f"Q{spec.query_number}",
                        "repetition": spec.repetition,
                        "verified": reset.verified,
                        "procedure": reset.procedure,
                    }
                )
            )
            os.environ[COLD_CACHE_HOST_PROCEDURE_ENV] = reset.procedure
            try:
                variant = {
                    **_single_format(resolved, spec.table_format),
                    "queries": [spec.query_number],
                    "repetitions": 1,
                    "warmups": 0,
                    "cache_state": "cold",
                    "repetition_number": spec.repetition,
                }
                status = max(
                    status,
                    _invoke_driver(
                        config,
                        variant,
                        argument_builder(variant),
                        table_format=spec.table_format,
                    ),
                )
            finally:
                os.environ.pop(COLD_CACHE_HOST_PROCEDURE_ENV, None)
    return max(status, _append_cross_format_query_gates(args, config, resolved))


def _versions(config: AppConfig) -> int:
    commands = {
        "docker": ["docker", "--version"],
        "docker_compose": ["docker", "compose", "version"],
        "git": ["git", "--version"],
    }
    values: dict[str, Any] = {
        "secchibench": __version__,
        "python": sys.version.split()[0],
        "configured_driver_service": config.project.driver_service,
    }
    for name, command in commands.items():
        result = run(command, cwd=config.project.root, check=False)
        values[name] = result.output.strip() if result.returncode == 0 else None
    compose_config = run(
        [
            "docker",
            "compose",
            "-f",
            str(config.project.compose_file),
            "config",
            "--images",
        ],
        cwd=config.project.root,
        check=False,
    )
    values["resolved_images"] = (
        compose_config.output.splitlines() if compose_config.returncode == 0 else []
    )
    print(json.dumps(values, indent=2, sort_keys=True))
    return 0 if values["docker"] and values["docker_compose"] else 1


def _run_sweep(args: argparse.Namespace, config: AppConfig, resolved: dict[str, Any]) -> int:
    sweeps = load_toml_table(config.project.root / "config" / "sweeps.toml")
    if args.knob not in sweeps:
        raise ConfigError(f"Unknown sweep knob {args.knob!r}; configured: {', '.join(sweeps)}")
    specification = sweeps[args.knob]
    if not isinstance(specification, dict):
        raise ConfigError(f"Invalid sweep specification for {args.knob}")
    values = args.values.split(",") if args.values else specification["values"]
    argument_name = specification["argument"]
    if not isinstance(argument_name, str):
        raise ConfigError("Sweep argument must be a string")
    supported_arguments = {
        "target_file_size_mb",
        "compression",
        "table_mode",
        "spark_shuffle_partitions",
        "adaptive_query_execution",
        "vectorized_reads",
        "ansi_mode",
    }
    if argument_name not in supported_arguments:
        raise ConfigError(
            f"Sweep {args.knob!r} is declared but requires Spark-session configuration; "
            "run it through experiment configuration after verifying the pinned stack"
        )
    statuses: list[int] = []
    for value in values:
        variant = dict(resolved)
        if argument_name in ("target_file_size_mb", "spark_shuffle_partitions"):
            variant[argument_name] = int(value)
        elif argument_name in ("adaptive_query_execution", "vectorized_reads", "ansi_mode"):
            variant[argument_name] = str(value).lower() == "true"
        else:
            variant[argument_name] = str(value).lower()
        load_args = argparse.Namespace(**{**vars(args), "overwrite": True})
        statuses.append(_run_load(load_args, config, variant))
        query_args = argparse.Namespace(
            **{
                **vars(args),
                "experiment": f"sweep-{args.knob}-{value}",
                "read_mode": "snapshot",
            }
        )
        statuses.append(_run_query(query_args, config, variant))
    return max(statuses, default=0)


def execute(args: argparse.Namespace, config: AppConfig) -> int:
    if args.command == "start":
        result = start(config)
        print(result.output, end="")
        return 0
    if args.command == "stop":
        result = stop(config)
        print(result.output, end="")
        return 0
    if args.command == "health":
        healthy, result = health(config)
        print(result.output, end="")
        return 0 if healthy else 1
    if args.command == "versions":
        return _versions(config)
    if args.command == "generate":
        arguments = [
            "--scale-factor",
            str(args.scale_factor),
            "--seed",
            str(1 if args.seed is None else args.seed),
            "--refresh-sets",
            str(args.refresh_sets),
        ]
        if args.overwrite:
            arguments.append("--overwrite")
        result = run_driver(config, "secchibench.spark_jobs.generate", arguments)
        print(result.output, end="")
        return result.returncode
    if args.command == "reset":
        removed = reset_local_paths(
            config, confirmation=args.confirm, include_data=args.include_data
        )
        print(json.dumps({"removed": [str(path) for path in removed]}, indent=2))
        return 0

    resolved = _resolved(args, config)
    if args.command == "analyze":
        run_dir = resolved["output_dir"] / resolved["run_id"]
        if not (run_dir / "manifest.json").is_file():
            raise ConfigError(f"Run does not exist: {run_dir}")
        report = analyze_run(
            run_dir,
            expected_repetitions=args.expected_repetitions or config.benchmark.repetitions,
            cv_threshold=config.benchmark.variability_cv_threshold,
            make_plots=args.plots,
        )
        print(json.dumps(report, indent=2, sort_keys=True))
        return 1 if report["invalid_or_failed_record_count"] else 0
    if resolved["warmups"] < 0:
        raise ConfigError("--warmups must be non-negative")
    _initialize_store(args, config, resolved)
    if args.command == "load":
        return _run_load(args, config, resolved)
    if args.command == "validate":
        status = _invoke_each_format(
            config,
            resolved,
            lambda variant: ["validate", *_driver_common(args, variant)],
        )
        return max(status, _append_cross_format_table_gate(args, config, resolved))
    if args.command == "query":
        return _run_query(args, config, resolved)
    if args.command == "storage":
        return _invoke_each_format(
            config,
            resolved,
            lambda variant: [
                "storage",
                *_driver_common(args, variant),
                "--small-file-threshold-mb",
                str(args.small_file_threshold_mb),
                "--phase",
                args.phase,
            ],
        )
    if args.command == "mutate":
        return _invoke_each_format(
            config,
            resolved,
            lambda variant: [
                "mutate",
                *_driver_common(args, variant),
                "--operation",
                args.operation,
                "--table",
                args.table,
                "--fraction",
                str(args.fraction),
                "--batch-number",
                str(args.batch_number),
                "--experiment",
                args.experiment,
            ],
        )
    if args.command in ("compact", "expire"):
        def maintenance_arguments(variant: dict[str, Any]) -> list[str]:
            value = [
                args.command,
                *_driver_common(args, variant),
                "--table",
                args.table,
            ]
            if args.command == "expire":
                value.extend(("--retention-hours", str(args.retention_hours)))
            return value

        return _invoke_each_format(config, resolved, maintenance_arguments)
    if args.command == "experiment":
        def experiment_arguments(variant: dict[str, Any]) -> list[str]:
            value = [
                "experiment",
                *_driver_common(args, variant),
                "--name",
                args.name,
                "--queries",
                ",".join(str(query) for query in variant["queries"]),
                "--repetitions",
                str(variant["repetitions"]),
                "--warmups",
                str(variant["warmups"]),
                "--seed",
                str(variant["seed"]),
                "--steps",
                str(args.steps),
                "--fractions",
                args.fractions,
                "--file-counts",
                ",".join(str(file_count) for file_count in args.file_counts),
            ]
            if args.compact_after_step is not None:
                value.extend(("--compact-after-step", str(args.compact_after_step)))
            if args.name == "concurrency":
                value.extend(("--readers", ",".join(str(count) for count in args.readers)))
                value.extend(("--passes", str(args.passes)))
            if variant.get("repetition_number") is not None:
                value.extend(("--repetition-number", str(variant["repetition_number"])))
            return value

        # The other families change the tables, so their steps must stay in order.
        invoke = (
            _invoke_rotated_repetitions
            if args.name in ROTATED_EXPERIMENTS
            else _invoke_each_format
        )
        status = invoke(config, resolved, experiment_arguments)
        status = max(status, _append_cross_format_query_gates(args, config, resolved))
        return status
    if args.command == "sweep":
        return _run_sweep(args, config, resolved)
    if args.command == "smoke":
        generation = argparse.Namespace(
            scale_factor=args.scale_factor,
            seed=1,
            refresh_sets=1,
            overwrite=args.overwrite_data,
        )
        status = execute(
            argparse.Namespace(command="generate", **vars(generation)),
            config,
        )
        if status:
            return status
        load_args = argparse.Namespace(**{**vars(args), "overwrite": True})
        status = _run_load(load_args, config, resolved)
        if status:
            return status
        status = _invoke_each_format(
            config,
            resolved,
            lambda variant: ["validate", *_driver_common(args, variant)],
        )
        status = max(status, _append_cross_format_table_gate(args, config, resolved))
        if status:
            return status
        query_args = argparse.Namespace(
            **{**vars(args), "experiment": "smoke", "read_mode": "snapshot"}
        )
        status = _run_query(query_args, config, resolved)
        if status:
            return status
        status = _invoke_each_format(
            config,
            resolved,
            lambda variant: [
                "storage",
                *_driver_common(args, variant),
                "--small-file-threshold-mb",
                "16",
                "--phase",
                "smoke-at-rest",
            ],
        )
        if status:
            return status
        report = analyze_run(
            resolved["output_dir"] / resolved["run_id"],
            expected_repetitions=resolved["repetitions"],
            cv_threshold=config.benchmark.variability_cv_threshold,
            make_plots=True,
        )
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    raise AssertionError(f"Unhandled command {args.command}")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        return execute(args, config)
    except (ConfigError, SafetyError, CommandError, RuntimeError, ValueError) as exc:
        print(f"secchibench: error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
