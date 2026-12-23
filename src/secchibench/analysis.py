"""Schema validation, aggregation, summary tables, and optional plots."""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

from secchibench.experiments import missing_repetitions
from secchibench.results import read_jsonl, write_csv, write_json_atomic
from secchibench.stats import summarize


class AnalysisError(RuntimeError):
    """Raised when a run fails an analysis admission gate."""

GROUP_FIELDS = (
    "experiment",
    "operation",
    "format",
    "query_id",
    "table",
    "scale_factor",
    "cache_state",
    "compression",
    "partitioning",
    "target_file_size_mb",
    "achieved_file_count",
    "table_mode",
    "read_mode",
    # Treatment levels of the experiment families.  Without these, merge-size
    # fractions, selectivity fractions and projection widths are pooled into
    # one summary group per format and the comparison the experiment exists to
    # make cannot be read off the summary.
    "selectivity_requested",
    "projected_columns",
)


def _group_value(value: Any) -> Any:
    """Make a record value usable as part of a grouping key."""
    if isinstance(value, list):
        return tuple(value)
    return value


def _render_group_value(value: Any) -> Any:
    if isinstance(value, tuple):
        return ";".join(str(item) for item in value)
    return value


def _group_records(
    records: Iterable[dict[str, Any]], metric: str
) -> dict[tuple[Any, ...], list[float]]:
    all_records = list(records)
    invalid_query_groups = {
        (
            record.get("experiment"),
            record.get("query_id"),
            record.get("workload_id"),
            record.get("repetition"),
            record.get("warmup"),
            record.get("cache_state"),
            record.get("scale_factor"),
        )
        for record in all_records
        if record.get("operation") == "query-equivalence" and record.get("status") == "invalid"
    }
    grouped: dict[tuple[Any, ...], list[float]] = defaultdict(list)
    for record in all_records:
        query_group = (
            record.get("experiment"),
            record.get("query_id"),
            record.get("workload_id"),
            record.get("repetition"),
            record.get("warmup"),
            record.get("cache_state"),
            record.get("scale_factor"),
        )
        if (
            record.get("warmup")
            or record.get("status") != "success"
            or not record.get("valid")
            or (record.get("operation") == "query" and query_group in invalid_query_groups)
            or not isinstance(record.get(metric), (int, float))
        ):
            continue
        key = tuple(_group_value(record.get(field)) for field in GROUP_FIELDS)
        grouped[key].append(float(record[metric]))
    return grouped


def aggregate(
    records: Iterable[dict[str, Any]],
    *,
    metric: str = "wall_time_ms",
    cv_threshold: float = 0.20,
) -> list[dict[str, Any]]:
    summaries: list[dict[str, Any]] = []
    for key, values in sorted(_group_records(records, metric).items(), key=lambda item: str(item[0])):
        summary = summarize(values, cv_threshold=cv_threshold).as_dict()
        row = dict(
            zip(GROUP_FIELDS, (_render_group_value(item) for item in key), strict=True)
        )
        row.update({"metric": metric, "unit": "ms" if metric.endswith("_ms") else "value"})
        row.update(summary)
        summaries.append(row)
    return summaries


def relative_speedups(
    summaries: Iterable[dict[str, Any]], *, baseline_format: str = "parquet"
) -> list[dict[str, Any]]:
    rows = list(summaries)
    comparison_fields = tuple(field for field in GROUP_FIELDS if field != "format")
    baseline: dict[tuple[Any, ...], float] = {}
    for row in rows:
        if row.get("format") == baseline_format:
            baseline[tuple(row.get(field) for field in comparison_fields)] = float(row["mean"])
    output: list[dict[str, Any]] = []
    for row in rows:
        key = tuple(row.get(field) for field in comparison_fields)
        baseline_mean = baseline.get(key)
        mean = float(row["mean"])
        output.append(
            {
                **row,
                "baseline_format": baseline_format,
                "baseline_mean": baseline_mean,
                "speedup_vs_baseline": (
                    baseline_mean / mean if baseline_mean is not None and mean else None
                ),
            }
        )
    return output


def markdown_table(rows: list[dict[str, Any]], fields: list[str]) -> str:
    if not rows:
        return "No valid measured observations were available.\n"
    header = "| " + " | ".join(fields) + " |"
    separator = "| " + " | ".join("---" for _ in fields) + " |"
    lines = [header, separator]
    for row in rows:
        values: list[str] = []
        for field in fields:
            value = row.get(field)
            if isinstance(value, float):
                values.append(f"{value:.6g}")
            else:
                values.append("" if value is None else str(value).replace("|", "\\|"))
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines) + "\n"


def generate_plot(
    summaries: list[dict[str, Any]], output_path: Path, data_path: Path
) -> tuple[bool, str]:
    write_csv(data_path, summaries)
    try:
        import matplotlib.pyplot as plt
    except ImportError:
        return False, "matplotlib is not installed; plot data CSV was generated"
    query_rows = [row for row in summaries if row.get("query_id")]
    if not query_rows:
        return False, "no query summary rows were available; plot data CSV was generated"
    labels = [
        f"{row.get('format')} {row.get('query_id')} SF{row.get('scale_factor')}"
        for row in query_rows
    ]
    means = [float(row["mean"]) for row in query_rows]
    errors = [
        [float(row["mean"]) - float(row["ci95_low"]) for row in query_rows],
        [float(row["ci95_high"]) - float(row["mean"]) for row in query_rows],
    ]
    figure_width = max(10.0, len(labels) * 0.55)
    figure, axis = plt.subplots(figsize=(figure_width, 6.0))
    axis.bar(range(len(labels)), means, yerr=errors, capsize=3)
    axis.set_xticks(range(len(labels)), labels, rotation=45, ha="right")
    axis.set_ylabel("Wall-clock latency (ms)")
    axis.set_title("TPC-H query latency with two-sided 95% Student t intervals")
    axis.set_ylim(bottom=0)
    axis.grid(axis="y", alpha=0.25)
    figure.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output_path, dpi=200)
    plt.close(figure)
    return True, "plot generated"


def _validate_manifest_consistency(
    run_dir: Path, records: Iterable[dict[str, Any]]
) -> None:
    manifest_path = run_dir / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AnalysisError(f"could not read analysis manifest {manifest_path}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise AnalysisError(f"analysis manifest {manifest_path} must contain a JSON object")

    required = ("profile", "publication_eligible")
    missing = [field for field in required if field not in manifest]
    if missing:
        raise AnalysisError(
            "manifest is missing admission fields: " + ", ".join(missing)
        )

    manifest_profile = manifest["profile"]
    manifest_publication = manifest["publication_eligible"]
    mismatches: list[str] = []
    for line_number, record in enumerate(records, 1):
        differences: list[str] = []
        if record.get("profile") != manifest_profile:
            differences.append(
                f"profile={record.get('profile')!r} (manifest {manifest_profile!r})"
            )
        if record.get("publication_eligible") != manifest_publication:
            differences.append(
                "publication_eligible="
                f"{record.get('publication_eligible')!r} (manifest {manifest_publication!r})"
            )
        if differences:
            mismatches.append(f"line {line_number}: " + "; ".join(differences))

    if mismatches:
        raise AnalysisError(
            "manifest profile/publication_eligible do not match raw records: "
            + "; ".join(mismatches[:5])
            + ("; ..." if len(mismatches) > 5 else "")
        )

    invocations_path = run_dir / "invocations.jsonl"
    if not invocations_path.is_file():
        return
    invocation_mismatches: list[str] = []
    for line_number, line in enumerate(
        invocations_path.read_text(encoding="utf-8").splitlines(), 1
    ):
        if not line.strip():
            continue
        try:
            invocation = json.loads(line)
        except json.JSONDecodeError as exc:
            raise AnalysisError(
                f"{invocations_path}:{line_number}: invalid JSON: {exc}"
            ) from exc
        if not isinstance(invocation, dict):
            raise AnalysisError(f"{invocations_path}:{line_number}: expected JSON object")
        differences = []
        if invocation.get("profile") != manifest_profile:
            differences.append(
                f"profile={invocation.get('profile')!r} (manifest {manifest_profile!r})"
            )
        if invocation.get("publication_eligible") != manifest_publication:
            differences.append(
                "publication_eligible="
                f"{invocation.get('publication_eligible')!r}"
                f" (manifest {manifest_publication!r})"
            )
        if differences:
            command = invocation.get("command")
            invocation_mismatches.append(
                f"line {line_number} (command {command!r}): " + "; ".join(differences)
            )

    if invocation_mismatches:
        raise AnalysisError(
            "manifest labels do not match every recorded invocation: "
            + "; ".join(invocation_mismatches[:5])
            + ("; ..." if len(invocation_mismatches) > 5 else "")
        )


def analyze_run(
    run_dir: Path,
    *,
    expected_repetitions: int,
    cv_threshold: float,
    make_plots: bool,
) -> dict[str, Any]:
    raw_path = run_dir / "raw" / "operations.jsonl"
    records = read_jsonl(raw_path)
    _validate_manifest_consistency(run_dir, records)
    summaries = aggregate(records, cv_threshold=cv_threshold)
    speedups = relative_speedups(summaries)
    missing = missing_repetitions(records, expected_repetitions)
    derived = run_dir / "derived"
    table_dir = derived / "tables"
    plot_dir = derived / "plots"
    plot_data_dir = derived / "plot-data"
    table_dir.mkdir(parents=True, exist_ok=True)
    write_csv(table_dir / "summary.csv", summaries)
    write_csv(table_dir / "relative-speedups.csv", speedups)
    fields = [
        "format",
        "query_id",
        "scale_factor",
        "cache_state",
        "count",
        "mean",
        "median",
        "p95",
        "standard_deviation",
        "coefficient_of_variation",
        "ci95_low",
        "ci95_high",
    ]
    (table_dir / "summary.md").write_text(markdown_table(summaries, fields), encoding="utf-8")
    missing_json = [
        {"group": list(key), "missing_repetitions": repetitions}
        for key, repetitions in missing.items()
    ]
    write_json_atomic(derived / "missing-repetitions.json", missing_json)
    plot_status = "plots disabled"
    plot_created = False
    if make_plots:
        plot_created, plot_status = generate_plot(
            summaries,
            plot_dir / "query-latency.png",
            plot_data_dir / "query-latency.csv",
        )
    report = {
        "raw_record_count": len(records),
        "valid_measured_record_count": sum(
            1
            for record in records
            if not record.get("warmup")
            and record.get("status") == "success"
            and record.get("valid")
        ),
        "invalid_or_failed_record_count": sum(
            1
            for record in records
            if record.get("status") != "unsupported"
            and (record.get("status") != "success" or not record.get("valid"))
        ),
        # Unsupported operations are not failures, but they are operations that
        # did not run: report them so a clean failure count cannot hide them.
        "unsupported_record_count": sum(
            1 for record in records if record.get("status") == "unsupported"
        ),
        "summary_group_count": len(summaries),
        "groups_with_missing_repetitions": len(missing),
        "groups_with_excessive_variability": sum(
            1 for row in summaries if row["excessive_variability"]
        ),
        "confidence_interval_method": "two-sided 95% Student t interval",
        "plot_created": plot_created,
        "plot_status": plot_status,
    }
    write_json_atomic(derived / "analysis-report.json", report)
    return report
