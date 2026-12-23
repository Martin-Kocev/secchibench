"""Consolidate admitted measurement runs into the paper's evidence tables.

Every per-run ``secchibench analyze`` summarises one run in isolation. The paper
needs cross-run tables -- CoW against MoR, SF=1 against SF=10, baseline against
post-mutation -- and nothing produced those. This script recomputes them from
``raw/operations.jsonl`` only, reusing ``secchibench.stats.summarize`` so the
confidence-interval method matches the per-run analyzer exactly.

It reads results; it never writes into a run directory. Output goes to
``<results-dir>/_paper/`` unless ``--output-dir`` says otherwise.

Admission is enforced here, not assumed: a run that is not measurement-profile,
not publication-eligible, built from a dirty tree, or carrying any invalid or
failed record is refused with its reason. Warm-ups, unsupported outcomes, and
invalid records never enter a latency summary.

Usage:  python scripts/python/build_paper_evidence.py [--results-dir DIR] [--output-dir DIR]
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "src"))

from secchibench.stats import summarize  # noqa: E402

RESULTS = REPO / "results"
OUT = RESULTS / "_paper"

# The admitted set, with the role each run plays in the paper. Anything absent
# from this map is excluded; EXCLUDED records why, so the exclusion is auditable
# rather than silent.
ADMITTED: dict[str, str] = {
    "sf1-load": "SF=1 bulk load, validation, baseline storage",
    "sf1-query": "SF=1 22-query warm matrix plus Q1/Q6/Q18 cold subset",
    "sf1-mutations": "SF=1 MERGE/RF1/RF2 and post-mutation storage",
    "sf1-refresh": "SF=1 incremental refresh, 5 steps, compaction after step 3",
    "sf1-merge-size": "SF=1 merge-size microbenchmark, copy-on-write",
    "sf1-metadata-planning": "SF=1 planning versus physical file count",
    "sf1-reload": "SF=1 baseline reload and restored storage",
    "sf1-selectivity": "SF=1 selectivity sweep (superseded baseline; see index)",
    "sf1-projection": "SF=1 projection sweep",
    "sf10-load": "SF=10 bulk load, validation, baseline storage",
    "sf10-anchor": "SF=10 Q1/Q6/Q18 warm and cold anchor",
    "sf1c-load": "SF=1 clean baseline reload after true reset",
    "sf1c-selectivity": "SF=1 selectivity sweep on the clean baseline",
    "sf1r-load": "SF=1 clean baseline for the configuration sweeps",
    "sf1r-sweep-file-size": "target_file_size sweep 32/128/512 MB",
    "sf1r-sweep-shuffle": "shuffle_partitions sweep",
    "sf1r-sweep-aqe": "adaptive_query_execution sweep",
    "sf1r-sweep-vectorized": "vectorized_reads sweep",
    "sf1r-mor-load": "SF=1 merge-on-read load and 1% merge",
    "sf1q-mor-load": "SF=1 merge-on-read baseline for query-mode",
    "sf1q-query-mode": "SF=1 snapshot versus read-optimized query mode",
    "sf1m-r3-mor-maint": "SF=1 merge-on-read maintenance with storage brackets",
    "sf1m-r2-merge-size-mor": "SF=1 merge-size microbenchmark, merge-on-read",
    "sf1m-r2-cow-maint": "SF=1 copy-on-write maintenance with storage brackets",
    "cold-sf1-v2": "SF=1 cold/warm separability protocol validation",
    "cold-sf10-v2": "SF=10 cold/warm diagnostic",
}

EXCLUDED: dict[str, str] = {
    "cold-sf1": (
        "164 of 197 driver-written records carry profile=development against a "
        "measurement manifest, and the manifest is dirty; superseded by cold-sf1-v2"
    ),
    "sf1-query-mode": "six invalid equivalence gates; abandoned, superseded by sf1q-query-mode",
    "sf1r-query-mode": "six invalid equivalence gates; abandoned, superseded by sf1q-query-mode",
    "sf1c-sweep-file-size": "31 partial records; host restarted mid-phase by Windows Update",
    "sf1m-mor-maint": "one failed compaction record; superseded by sf1m-r3-mor-maint",
    "sf1m-r2-mor-maint": (
        "Hudi compaction was a timed no-op: run_compaction(op => 'run') found no "
        "scheduled plan (zero Spark tasks, unchanged inventory); superseded by "
        "sf1m-r3-mor-maint"
    ),
}

FORMATS = ("parquet", "iceberg", "delta", "hudi")


def _level(value: Any) -> Any:
    """Treatment levels must be hashable; `projected_columns` arrives as a list."""
    if isinstance(value, list):
        return ",".join(str(item) for item in value)
    return value


def load(run: str) -> list[dict[str, Any]]:
    path = RESULTS / run / "raw" / "operations.jsonl"
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def admit(run: str) -> list[dict[str, Any]]:
    """Return a run's records, or raise if it fails the admission gate."""
    manifest = json.loads((RESULTS / run / "manifest.json").read_text(encoding="utf-8"))
    if manifest["profile"] != "measurement":
        raise SystemExit(f"{run}: profile is {manifest['profile']}, not measurement")
    if not manifest["publication_eligible"]:
        raise SystemExit(f"{run}: manifest is not publication-eligible")
    if manifest["environment"]["git"]["dirty"]:
        raise SystemExit(f"{run}: built from a dirty working tree")
    records = load(run)
    for record in records:
        if record.get("profile") != "measurement" or not record.get("publication_eligible"):
            raise SystemExit(f"{run}: a record's labels disagree with the manifest")
        if record.get("status") in ("invalid", "failed"):
            raise SystemExit(f"{run}: contains an invalid or failed record")
    return records


def measured_queries(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        record
        for record in records
        if record.get("operation") == "query"
        and record.get("status") == "success"
        and not record.get("warmup")
        and record.get("wall_time_ms") is not None
    ]


def write_csv(name: str, header: list[str], rows: list[list[Any]]) -> Path:
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / name
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)
    return path


def stat_columns(values: list[float]) -> list[Any]:
    summary = summarize(values)
    return [
        summary.count,
        round(summary.mean, 3),
        round(summary.median, 3),
        round(summary.p95, 3),
        round(summary.standard_deviation, 3),
        round(summary.coefficient_of_variation, 4),
        round(summary.ci95_low, 3),
        round(summary.ci95_high, 3),
        summary.excessive_variability,
    ]


STAT_HEADER = [
    "n", "mean_ms", "median_ms", "p95_ms", "sd_ms",
    "cv", "ci95_low", "ci95_high", "high_cv",
]


def table_query_latency() -> list[str]:
    """Per-format query latency at both scale factors, warm and cold."""
    rows: list[list[Any]] = []
    for run, scale in (("sf1-query", 1.0), ("sf10-anchor", 10.0)):
        buckets: dict[tuple[str, str, str], list[float]] = defaultdict(list)
        for record in measured_queries(admit(run)):
            key = (record["format"], str(record["query_id"]), str(record["cache_state"]))
            buckets[key].append(float(record["wall_time_ms"]))
        for (table_format, query_id, cache), values in sorted(buckets.items()):
            rows.append([run, scale, table_format, query_id, cache, *stat_columns(values)])
    path = write_csv(
        "query-latency.csv",
        ["run", "scale_factor", "format", "query_id", "cache_state", *STAT_HEADER],
        rows,
    )
    return [f"query-latency.csv: {len(rows)} cells -> {path.name}"]


def table_storage() -> list[str]:
    """Storage composition per format per phase, summed across tables."""
    rows: list[list[Any]] = []
    sources = [
        ("sf1-load", 1.0, "baseline"),
        ("sf1-mutations", 1.0, "after-mutation"),
        ("sf1-reload", 1.0, "baseline-restored-via-overwrite"),
        ("sf1c-load", 1.0, "baseline-after-true-reset"),
        ("sf10-load", 10.0, "baseline"),
        ("sf1m-r2-cow-maint", 1.0, "cow-maintenance-arm"),
        ("sf1m-r3-mor-maint", 1.0, "mor-maintenance-arm"),
        ("sf1q-mor-load", 1.0, "mor-baseline"),
    ]
    for run, scale, label in sources:
        totals: dict[tuple[str, str], dict[str, float]] = defaultdict(
            lambda: defaultdict(float)
        )
        for record in admit(run):
            if record.get("operation") != "storage" or record.get("status") != "success":
                continue
            # `--phase` is serialised into the `experiment` field.
            phase = str(record.get("experiment") or label)
            bucket = totals[(record["format"], phase)]
            for field in ("physical_bytes", "data_bytes", "metadata_bytes", "small_file_count"):
                value = record.get(field)
                if value is not None:
                    bucket[field] += float(value)
            bucket["tables"] += 1
        for (table_format, phase), bucket in sorted(totals.items()):
            physical = bucket["physical_bytes"]
            rows.append(
                [
                    run,
                    scale,
                    label,
                    phase,
                    table_format,
                    int(bucket["tables"]),
                    int(physical),
                    int(bucket["data_bytes"]),
                    int(bucket["metadata_bytes"]),
                    round(100 * bucket["metadata_bytes"] / physical, 4) if physical else "",
                    int(bucket["small_file_count"]),
                ]
            )
    path = write_csv(
        "storage-composition.csv",
        [
            "run", "scale_factor", "arm", "phase", "format", "tables",
            "physical_bytes", "data_bytes", "metadata_bytes", "metadata_percent",
            "small_file_count",
        ],
        rows,
    )
    return [f"storage-composition.csv: {len(rows)} rows -> {path.name}"]


def table_write_and_mutation() -> list[str]:
    """Bulk-load totals and every mutation operation, including unsupported ones."""
    rows: list[list[Any]] = []
    for run, scale in (("sf1-load", 1.0), ("sf10-load", 10.0)):
        for record in admit(run):
            if record.get("operation") != "bulk-load" or record.get("status") != "success":
                continue
            rows.append(
                [
                    run, scale, record["format"], "bulk-load", record.get("table"), "",
                    record.get("status"), round(float(record["wall_time_ms"]), 3),
                    record.get("rows_written"), record.get("rows_per_second"), "",
                ]
            )
    mutation_runs = [
        ("sf1-mutations", 1.0, "copy-on-write"),
        ("sf1-merge-size", 1.0, "copy-on-write"),
        ("sf1m-r2-merge-size-mor", 1.0, "merge-on-read"),
        ("sf1q-mor-load", 1.0, "merge-on-read"),
        ("sf1m-r2-cow-maint", 1.0, "copy-on-write"),
        ("sf1m-r3-mor-maint", 1.0, "merge-on-read"),
    ]
    for run, scale, mode in mutation_runs:
        for record in admit(run):
            if record.get("operation") not in ("merge", "rf1", "rf2", "update", "delete"):
                continue
            wall = record.get("wall_time_ms")
            rows.append(
                [
                    run, scale, record["format"], record["operation"], record.get("table"),
                    mode, record.get("status"),
                    round(float(wall), 3) if wall is not None else "",
                    record.get("rows_written"), record.get("rows_per_second"),
                    record.get("rows_changed"),
                ]
            )
    path = write_csv(
        "write-and-mutation.csv",
        [
            "run", "scale_factor", "format", "operation", "table", "table_mode",
            "status", "wall_time_ms", "rows_written", "rows_per_second", "rows_changed",
        ],
        rows,
    )
    return [f"write-and-mutation.csv: {len(rows)} rows -> {path.name}"]


def table_maintenance() -> list[str]:
    """Maintenance cost, and the storage bracket that surrounds the whole phase.

    The bracket is deliberately *not* attributed to a single operation. In the
    copy-on-write arm one `after-mutation` -> `after-maintenance` pair surrounds
    `compact` and `expire` together, so no per-operation reclamation is
    separable from it; the `bracket_covers` column says what each delta actually
    measures.

    Both arms ran `expire --retention-hours 168`, the floor Delta's VACUUM
    enforces. On a warehouse minutes old nothing is older than seven days, so
    expiry was a successful no-op and the superseded files compaction
    supersedes were all still retained when the second bracket was taken. The
    positive `physical_delta_bytes` below is therefore the cost of compaction's
    rewrite under full retention -- it is not evidence that maintenance grows a
    table in steady state, and must not be reported as such.
    """
    rows: list[list[Any]] = []
    arms = (
        ("sf1m-r2-cow-maint", "copy-on-write", "compact + expire(168h)"),
        ("sf1m-r3-mor-maint", "merge-on-read", "compact only"),
    )
    for run, mode, covers in arms:
        records = admit(run)
        before: dict[str, float] = defaultdict(float)
        after: dict[str, float] = defaultdict(float)
        for record in records:
            if record.get("operation") != "storage" or record.get("status") != "success":
                continue
            phase = str(record.get("experiment") or "")
            target = after if "after-maintenance" in phase else before
            target[record["format"]] += float(record.get("physical_bytes") or 0)
        for record in records:
            if record.get("operation") not in ("compact", "expire"):
                continue
            table_format = record["format"]
            wall = record.get("wall_time_ms")
            pre, post = before.get(table_format, 0.0), after.get(table_format, 0.0)
            supported = record.get("status") == "success"
            rows.append(
                [
                    run, mode, table_format, record["operation"], record.get("status"),
                    round(float(wall), 3) if wall is not None else "",
                    str(record.get("error") or ""),
                    record.get("table"),
                    covers if supported else "no maintenance ran for this format",
                    int(pre), int(post),
                    int(post - pre) if supported else 0,
                    round(100 * (post - pre) / pre, 4) if (supported and pre) else "",
                ]
            )
    path = write_csv(
        "maintenance.csv",
        [
            "run", "table_mode", "format", "operation", "status", "wall_time_ms",
            "unsupported_reason", "target_table", "bracket_covers",
            "physical_before_bytes", "physical_after_bytes",
            "physical_delta_bytes", "physical_delta_percent",
        ],
        rows,
    )
    return [
        f"maintenance.csv: {len(rows)} rows -> {path.name}",
        "  NOTE: expiry ran at the 168 h retention floor, so no file was eligible;"
        " the storage delta is compaction's rewrite under full retention.",
    ]


def table_experiments() -> list[str]:
    """Experiment-family query latency, grouped by each family's treatment level."""
    rows: list[list[Any]] = []
    families = [
        ("sf1-refresh", "incremental-refresh", "workload_id"),
        ("sf1-metadata-planning", "metadata-planning", "achieved_file_count"),
        ("sf1c-selectivity", "selectivity", "selectivity_requested"),
        ("sf1-selectivity", "selectivity", "selectivity_requested"),
        ("sf1-projection", "projection", "projected_columns"),
        ("sf1q-query-mode", "query-mode", "read_mode"),
    ]
    for run, family, level_field in families:
        buckets: dict[tuple[str, Any, str], dict[str, list[float]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for record in measured_queries(admit(run)):
            key = (record["format"], _level(record.get(level_field)), str(record.get("query_id")))
            buckets[key]["wall"].append(float(record["wall_time_ms"]))
            timers = (
                ("planning", "planning_time_ms"),
                ("execution", "execution_time_ms"),
            )
            for metric, field in timers:
                value = record.get(field)
                if value is not None:
                    buckets[key][metric].append(float(value))
        ordered = sorted(buckets.items(), key=lambda kv: str(kv[0]))
        for (table_format, level, query_id), metrics in ordered:
            planning = metrics["planning"]
            execution = metrics["execution"]
            rows.append(
                [
                    run, family, table_format, level_field, level, query_id,
                    *stat_columns(metrics["wall"]),
                    round(summarize(planning).median, 3) if planning else "",
                    round(summarize(execution).median, 3) if execution else "",
                ]
            )
    path = write_csv(
        "experiment-families.csv",
        [
            "run", "family", "format", "level_field", "level", "query_id",
            *STAT_HEADER, "planning_median_ms", "execution_median_ms",
        ],
        rows,
    )
    return [f"experiment-families.csv: {len(rows)} rows -> {path.name}"]


def sweep_level(record: dict[str, Any], knob: str) -> str:
    """The treatment level of a sweep record, read from its experiment name.

    ``secchibench sweep --knob K`` names every record ``sweep-K-<value>``. The
    query-side knobs are applied at runtime with ``spark.conf.set``, so no
    record field or ``environment.spark_config`` entry carries the level; a
    record without one is refused rather than pooled with the other levels.
    """
    prefix = f"sweep-{knob}-"
    experiment = str(record.get("experiment") or "")
    if not experiment.startswith(prefix) or experiment == prefix:
        raise ValueError(f"record has no sweep level for {knob!r}: experiment={experiment!r}")
    return experiment[len(prefix):]


def table_sweeps() -> list[str]:
    """One-knob sensitivity, every knob in one table with its held constants."""
    rows: list[list[Any]] = []
    # (run, CLI knob name used in the experiment name, reported knob label)
    knobs = [
        ("sf1r-sweep-file-size", "target_file_size", "target_file_size_mb"),
        ("sf1r-sweep-shuffle", "shuffle_partitions", "spark_shuffle_partitions"),
        ("sf1r-sweep-aqe", "adaptive_query_execution", "adaptive_query_execution"),
        ("sf1r-sweep-vectorized", "vectorized_reads", "vectorized_reads"),
    ]
    for run, cli_knob, knob in knobs:
        buckets: dict[tuple[str, Any, str, str], list[float]] = defaultdict(list)
        for record in measured_queries(admit(run)):
            key = (
                record["format"], sweep_level(record, cli_knob), str(record.get("query_id")),
                str(record.get("cache_state")),
            )
            buckets[key].append(float(record["wall_time_ms"]))
        for (table_format, level, query_id, cache), values in sorted(
            buckets.items(), key=lambda kv: str(kv[0])
        ):
            rows.append([run, knob, table_format, level, query_id, cache, *stat_columns(values)])
    path = write_csv(
        "configuration-sweeps.csv",
        ["run", "knob", "format", "level", "query_id", "cache_state", *STAT_HEADER],
        rows,
    )
    return [f"configuration-sweeps.csv: {len(rows)} rows -> {path.name}"]


def table_correctness() -> list[str]:
    """Every correctness and equivalence gate across the admitted set."""
    rows: list[list[Any]] = []
    totals = {"checks": 0, "failures": 0}
    for run in sorted(ADMITTED):
        gates = passed = unsupported = 0
        nested = nested_failed = 0
        for record in admit(run):
            checks = record.get("correctness_checks")
            if not isinstance(checks, dict):
                continue
            if record.get("operation") == "query-equivalence":
                gates += 1
                if record.get("status") == "unsupported":
                    unsupported += 1
                elif checks.get("passed"):
                    passed += 1
            for value in checks.values():
                if isinstance(value, dict) and "passed" in value:
                    nested += 1
                    if value["passed"] is not True:
                        nested_failed += 1
            if "passed" in checks and record.get("operation") != "query-equivalence":
                nested += 1
                if checks["passed"] is not True:
                    nested_failed += 1
        totals["checks"] += nested
        totals["failures"] += nested_failed
        rows.append([
            run, gates, passed, unsupported,
            gates - passed - unsupported, nested, nested_failed,
        ])
    path = write_csv(
        "correctness-gates.csv",
        [
            "run", "equivalence_gates", "gates_passed", "gates_unsupported",
            "gates_failed", "other_checks", "other_check_failures",
        ],
        rows,
    )
    return [
        f"correctness-gates.csv: {len(rows)} runs -> {path.name}",
        f"  total non-gate checks {totals['checks']}, failures {totals['failures']}",
    ]


def main(argv: list[str] | None = None) -> int:
    global RESULTS, OUT
    parser = argparse.ArgumentParser(description="Rebuild the consolidated evidence tables")
    parser.add_argument("--results-dir", type=Path, default=REPO / "results")
    parser.add_argument("--output-dir", type=Path, help="default: <results-dir>/_paper")
    args = parser.parse_args(argv)
    RESULTS = args.results_dir.resolve()
    OUT = args.output_dir.resolve() if args.output_dir else RESULTS / "_paper"
    OUT.mkdir(parents=True, exist_ok=True)
    notes: list[str] = []
    for builder in (
        table_query_latency,
        table_storage,
        table_write_and_mutation,
        table_maintenance,
        table_experiments,
        table_sweeps,
        table_correctness,
    ):
        notes.extend(builder())
    index = {
        "admitted_runs": ADMITTED,
        "excluded_runs": EXCLUDED,
        "confidence_interval_method": (
            "two-sided 95% Student t interval (secchibench.stats.summarize)"
        ),
        "exclusions_applied": [
            "warm-up repetitions",
            "records with status invalid, failed, or unsupported",
            "records without a wall-time timer",
        ],
    }
    (OUT / "evidence-index.json").write_text(
        json.dumps(index, indent=2, sort_keys=True), encoding="utf-8"
    )
    print("\n".join(notes))
    print(f"\nadmitted runs: {len(ADMITTED)}   excluded runs: {len(EXCLUDED)}")
    print(f"output: {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
