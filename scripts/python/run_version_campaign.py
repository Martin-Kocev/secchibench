"""Measure all four formats on Spark 3.5 and Spark 4.1, alternating the two.

Every arm runs once per Spark version, starting from an empty warehouse, and
the version that goes first changes from arm to arm. Each version has its own
Compose project, so neither can see the other's tables. Run IDs start with
``s35-`` or ``s41-``.

Without ``--execute`` this script only prints the commands. With it, every arm
begins with ``docker compose down -v``, which DELETES the Docker volumes of the
two Compose projects named in the ``.env.measurement*.example`` files.

Finished steps are recorded in ``logs/version-campaign.jsonl``. After an
interruption, move the unfinished run directories out of ``results/`` and start
again with ``--resume``: finished arms are skipped.

Usage:
  python scripts/python/run_version_campaign.py                # print the plan
  python scripts/python/run_version_campaign.py --execute --confirm "DELETE DOCKER VOLUMES"
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
CONFIG = "config/measurement.toml"
CONFIRMATION = "DELETE DOCKER VOLUMES"
LOG = REPO / "logs" / "version-campaign.jsonl"
VERSIONS = {
    "s35": ".env.measurement.example",
    "s41": ".env.measurement.spark41.example",
}
#: Loads and writes run one format after another, so each repeat starts with a
#: different format.
ORDERS = (
    "parquet,iceberg,delta,hudi",
    "delta,hudi,parquet,iceberg",
    "hudi,delta,iceberg,parquet",
)


class CampaignError(RuntimeError):
    """Raised when the campaign cannot continue."""


@dataclass(frozen=True)
class Arm:
    name: str
    scale_factors: tuple[int, ...]
    #: ``(run_id, arguments)`` pairs; the version prefix is added to the run ID.
    steps: tuple[tuple[str, str], ...]


SF1 = "--scale-factor 1"
SF10 = "--scale-factor 10"
MERGE = "--operation merge --table lineitem --fraction 0.01"
SWEEP = f"{SF1} --queries 1,6,18 --repetitions 3 --warmups 1"


def _writes(repeat: int) -> Arm:
    formats = f"--format {ORDERS[repeat - 1]} {SF1}"
    run_id = f"sf1-writes-r{repeat}"
    merge_size = f"sf1-merge-size-r{repeat}"
    return Arm(
        f"writes-{repeat}",
        (1,),
        (
            (run_id, f"load {formats}"),
            (run_id, f"storage {formats} --phase baseline"),
            (run_id, f"mutate {formats} {MERGE}"),
            (run_id, f"mutate {formats} --operation rf1 --batch-number 1"),
            (run_id, f"mutate {formats} --operation rf2 --batch-number 1"),
            (run_id, f"storage {formats} --phase after-mutation"),
            (run_id, f"compact {formats} --table lineitem"),
            (run_id, f"expire {formats} --table lineitem --retention-hours 168"),
            (run_id, f"storage {formats} --phase after-maintenance"),
            (run_id, "analyze --expected-repetitions 1"),
            # merge-size reloads lineitem itself before each fraction.
            (merge_size, f"experiment --name merge-size {formats} --fractions 0.001,0.01,0.1"),
            (merge_size, "analyze --expected-repetitions 1"),
        ),
    )


def _merge_on_read(repeat: int) -> Arm:
    order = "iceberg,hudi" if repeat % 2 else "hudi,iceberg"
    formats = f"--format {order} {SF1} --table-mode merge-on-read"
    run_id = f"sf1-mor-r{repeat}"
    merge_size = f"sf1-mor-merge-size-r{repeat}"
    query_mode = (
        (
            "sf1-query-mode",
            f"experiment --name query-mode {formats} --repetitions 5 --warmups 1",
        ),
        ("sf1-query-mode", "analyze --expected-repetitions 5"),
    )
    return Arm(
        f"mor-{repeat}",
        (1,),
        (
            (run_id, f"load {formats}"),
            (run_id, f"mutate {formats} {MERGE}"),
            (run_id, f"storage {formats} --phase after-mutation"),
            # Needs the merge, but must come before compaction removes it.
            *(query_mode if repeat == 1 else ()),
            (run_id, f"compact {formats} --table lineitem"),
            (run_id, f"storage {formats} --phase after-maintenance"),
            (run_id, "analyze --expected-repetitions 1"),
            (merge_size, f"experiment --name merge-size {formats} --fractions 0.001,0.01,0.1"),
            (merge_size, "analyze --expected-repetitions 1"),
        ),
    )


def _concurrency(run_id: str, options: str) -> tuple[tuple[str, str], ...]:
    return (
        (
            run_id,
            f"experiment --name concurrency {options} --queries 1,6,18 --repetitions 3 "
            "--warmups 1 --passes 3 --fractions 0.001",
        ),
        (run_id, "analyze --expected-repetitions 3"),
    )


def _sweep(knob: str, values: str = "") -> tuple[tuple[str, str], ...]:
    run_id = f"sf1-sweep-{knob.replace('_', '-')}"
    chosen = f" --values {values}" if values else ""
    return (
        (run_id, f"sweep --knob {knob}{chosen} {SWEEP}"),
        (run_id, "analyze --expected-repetitions 3"),
    )


ARMS: tuple[Arm, ...] = (
    Arm(
        "queries",
        (1,),
        (
            ("sf1-load", f"load {SF1}"),
            ("sf1-load", f"validate {SF1}"),
            ("sf1-load", f"storage {SF1} --phase baseline"),
            ("sf1-load", "analyze --expected-repetitions 1"),
            ("sf1-query", f"query {SF1} --repetitions 5 --warmups 1 --cache-state both"),
            ("sf1-query", "analyze --expected-repetitions 5"),
            ("sf1-selectivity", f"experiment --name selectivity {SF1} --repetitions 5 --warmups 1"),
            ("sf1-selectivity", "analyze --expected-repetitions 5"),
            ("sf1-projection", f"experiment --name projection {SF1} --repetitions 5 --warmups 1"),
            ("sf1-projection", "analyze --expected-repetitions 5"),
        ),
    ),
    _writes(1),
    Arm(
        "sf10",
        (10,),
        (
            ("sf10-load", f"load {SF10}"),
            ("sf10-load", f"validate {SF10}"),
            ("sf10-load", f"storage {SF10} --phase baseline"),
            ("sf10-load", "analyze --expected-repetitions 1"),
            (
                "sf10-query",
                f"query {SF10} --queries 1,6,18 --repetitions 5 --warmups 1 --cache-state both",
            ),
            ("sf10-query", "analyze --expected-repetitions 5"),
        ),
    ),
    _writes(2),
    _merge_on_read(1),
    Arm(
        "refresh",
        (1,),
        (
            ("sf1-refresh-load", f"load {SF1}"),
            (
                "sf1-refresh",
                f"experiment --name incremental-refresh {SWEEP} --steps 5 --compact-after-step 3",
            ),
            ("sf1-refresh", "analyze --expected-repetitions 3"),
            (
                "sf1-file-count",
                f"experiment --name metadata-planning {SF1} --file-counts 8,32,128 "
                "--repetitions 3 --warmups 1",
            ),
            ("sf1-file-count", "analyze --expected-repetitions 3"),
        ),
    ),
    _writes(3),
    _merge_on_read(2),
    Arm(
        "concurrency",
        (1,),
        (
            ("sf1-concurrency-load", f"load {SF1}"),
            *_concurrency("sf1-concurrency", f"{SF1} --readers 0,1,2,4"),
        ),
    ),
    _merge_on_read(3),
    Arm(
        "concurrency-mor",
        (1,),
        (
            (
                "sf1-concurrency-mor-load",
                f"load --format iceberg,hudi {SF1} --table-mode merge-on-read",
            ),
            *_concurrency(
                "sf1-concurrency-mor",
                f"--format iceberg,hudi {SF1} --table-mode merge-on-read --readers 0,4",
            ),
        ),
    ),
    Arm("sweep-session", (1,), (*_sweep("vectorized_reads"), *_sweep("adaptive_query_execution"))),
    Arm("sweep-ansi", (1,), _sweep("ansi_mode")),
    Arm("sweep-shuffle", (1,), _sweep("shuffle_partitions")),
    Arm("sweep-file-size", (1,), _sweep("target_file_size", "32,128,512")),
)


def plan(arms: list[Arm], versions: list[str]) -> list[tuple[Arm, str]]:
    """Run every arm on each version, reversing the version order each time."""
    return [
        (arm, version)
        for index, arm in enumerate(arms)
        for version in (versions if index % 2 == 0 else versions[::-1])
    ]


def cli_arguments(version: str, run_id: str, arguments: str) -> list[str]:
    return ["--config", CONFIG, *arguments.split(), "--run-id", f"{version}-{run_id}"]


def _environment(version: str) -> dict[str, str]:
    return {
        **os.environ,
        "PYTHONPATH": str(REPO / "src"),
        "COMPOSE_ENV_FILES": str(REPO / VERSIONS[version]),
        # Without cAdvisor the CPU and memory fields of every record stay empty.
        "COMPOSE_PROFILES": "container-metrics",
    }


def _run(version: str, command: list[str]) -> None:
    print(f"\n{dt.datetime.now():%F %T} [{version}] $ {' '.join(command)}", flush=True)
    code = subprocess.run(command, cwd=REPO, env=_environment(version), check=False).returncode
    if code:
        raise CampaignError(f"exit code {code}: {' '.join(command)}")


def _secchibench(version: str, *arguments: str) -> None:
    _run(version, [sys.executable, "-m", "secchibench", *arguments])


def _note(event: str, arm: Arm, version: str, **values: object) -> None:
    LOG.parent.mkdir(exist_ok=True)
    line = {
        "time": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "event": event, "arm": arm.name, "version": version, **values,
    }
    with LOG.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(line) + "\n")


def finished() -> set[tuple[str, str]]:
    if not LOG.is_file():
        return set()
    lines = [json.loads(line) for line in LOG.read_text(encoding="utf-8").splitlines() if line]
    return {(line["arm"], line["version"]) for line in lines if line["event"] == "arm-finished"}


def check_ready(steps: list[tuple[Arm, str]]) -> None:
    """Refuse to start when records would be unusable or a run ID is taken."""
    problems = []
    status = subprocess.run(
        ["git", "status", "--porcelain"], cwd=REPO, text=True, capture_output=True, check=False
    )
    if status.returncode or status.stdout.strip():
        problems.append("the Git working tree is not clean; commit your changes first")
    if (REPO / ".env").exists():
        problems.append(".env exists; move it away so that it cannot be used by mistake")
    for scale in sorted({scale for arm, _ in steps for scale in arm.scale_factors}):
        data = REPO / "data" / "canonical" / f"sf-{scale}"
        if not (data / "generation-manifest.json").is_file():
            problems.append(f"no source data for SF={scale}; see docs/REPRODUCING.md")
        elif scale == 1 and not (data / "refresh" / "delete.1").is_file():
            problems.append("SF=1 data lacks refresh set 1; regenerate with --refresh-sets 1")
    for arm, version in steps:
        for run_id in dict.fromkeys(run_id for run_id, _ in arm.steps):
            if (REPO / "results" / f"{version}-{run_id}").exists():
                problems.append(f"results/{version}-{run_id} already exists")
    if problems:
        raise CampaignError("not ready:\n  - " + "\n  - ".join(problems))


def check_spark_metrics(run_dir: Path) -> None:
    """Fail when no query of a run has Spark metrics.

    A query succeeds even if its event log cannot be read, so without this check
    a wrong event-log setting would only show after the whole campaign.
    """
    path = run_dir / "raw" / "operations.jsonl"
    if not path.is_file():
        raise CampaignError(f"no records in {run_dir}")
    records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]
    # Concurrent queries share one event log, so they have no metrics of their own.
    queries = [
        record for record in records
        if record["operation"] == "query" and record["status"] == "success"
        and not str(record.get("experiment") or "").startswith("concurrency")
    ]
    if queries and all(record.get("spark_task_count") is None for record in queries):
        raise CampaignError(f"no query in {run_dir.name} has Spark metrics; check the event log")


def _archive_event_logs(version: str, arm: Arm) -> None:
    target = REPO / "results" / "_spark-events" / f"{version}-{arm.name}"
    target.mkdir(parents=True, exist_ok=True)
    _run(version, ["docker", "compose", "cp", "spark-history:/opt/spark/events/.", str(target)])


def run(steps: list[tuple[Arm, str]], cooldown_minutes: float) -> int:
    """Run every step; a failed arm is reported and the next one still runs."""
    check_ready(steps)
    failed = []
    for index, (arm, version) in enumerate(steps):
        if index and cooldown_minutes:
            print(f"cooling down for {cooldown_minutes:g} minutes", flush=True)
            time.sleep(cooldown_minutes * 60)
        print(f"\n=== {arm.name} on {version}", flush=True)
        _note("arm-started", arm, version)
        started = time.monotonic()
        try:
            _run(version, ["docker", "compose", "down", "-v"])
            _secchibench(version, "--config", CONFIG, "start")
            for run_id, arguments in arm.steps:
                _secchibench(version, *cli_arguments(version, run_id, arguments))
                check_spark_metrics(REPO / "results" / f"{version}-{run_id}")
            _archive_event_logs(version, arm)
        except CampaignError as exc:
            failed.append(f"{version} {arm.name}: {exc}")
            print(f"!!! {failed[-1]}", file=sys.stderr, flush=True)
            _note("arm-failed", arm, version, error=str(exc))
        else:
            minutes = round((time.monotonic() - started) / 60, 1)
            _note("arm-finished", arm, version, minutes=minutes)
        # Stop this version so that the other one has the machine to itself.
        subprocess.run(
            ["docker", "compose", "stop"], cwd=REPO, env=_environment(version), check=False
        )
    print(f"\ncampaign finished; failed arms: {failed or 'none'}", flush=True)
    return 1 if failed else 0


def print_plan(steps: list[tuple[Arm, str]]) -> None:
    for arm, version in steps:
        print(f"\n# {arm.name} on {version} ({VERSIONS[version]})")
        for run_id, arguments in arm.steps:
            print("secchibench " + " ".join(cli_arguments(version, run_id, arguments)))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--arm", action="append", choices=[arm.name for arm in ARMS])
    parser.add_argument("--version", action="append", choices=list(VERSIONS))
    parser.add_argument("--resume", action="store_true", help="skip arms that already finished")
    parser.add_argument("--execute", action="store_true", help="run instead of printing")
    parser.add_argument("--confirm", help=f'must be "{CONFIRMATION}" with --execute')
    parser.add_argument("--cooldown-minutes", type=float, default=5.0)
    args = parser.parse_args(argv)
    arms = [arm for arm in ARMS if not args.arm or arm.name in args.arm]
    steps = plan(arms, args.version or list(VERSIONS))
    if args.resume:
        done = finished()
        steps = [(arm, version) for arm, version in steps if (arm.name, version) not in done]
    if not args.execute:
        print_plan(steps)
        return 0
    if args.confirm != CONFIRMATION:
        parser.error(f'--execute deletes Docker volumes and needs --confirm "{CONFIRMATION}"')
    try:
        return run(steps, args.cooldown_minutes)
    except CampaignError as exc:
        print(f"campaign stopped: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
