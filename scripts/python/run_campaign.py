"""Run the measurement campaign behind the published results.

The campaign is a list of arms. Each arm starts from an empty warehouse and
runs one or more run IDs through the ``secchibench`` command line. The run IDs
match those in ``build_paper_evidence.py``, so your own results can be turned
into the same tables.

Without ``--execute`` this script only prints the commands. With it, every arm
begins with ``docker compose down -v``, which DELETES the Docker volumes of
this Compose project (all loaded tables). Results under ``results/`` and source
data under ``data/`` are kept.

Usage:
  python scripts/python/run_campaign.py                       # print the plan
  python scripts/python/run_campaign.py --arm sf1-main        # print one arm
  python scripts/python/run_campaign.py --execute --confirm "DELETE DOCKER VOLUMES"
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
CONFIG = "config/measurement.toml"
CONFIRMATION = "DELETE DOCKER VOLUMES"


class CampaignError(RuntimeError):
    """Raised when an arm cannot continue."""


@dataclass(frozen=True)
class Arm:
    name: str
    description: str
    scale_factors: tuple[int, ...]
    #: ``(run_id, arguments)`` pairs; ``--run-id`` is appended to each.
    steps: tuple[tuple[str, str], ...]

    @property
    def run_ids(self) -> list[str]:
        return list(dict.fromkeys(run_id for run_id, _ in self.steps))


ALL = "--format all --scale-factor 1"
MOR = "--format iceberg,hudi --scale-factor 1 --table-mode merge-on-read"
COW = "--format all --scale-factor 1 --table-mode copy-on-write"
SWEEP = f"{ALL} --queries 1,6,18 --repetitions 3 --warmups 1"
COLD = "--queries 1,6,18 --repetitions 5 --warmups 1 --cache-state both"
MERGE = "--operation merge --table lineitem --fraction 0.01"

ARMS: tuple[Arm, ...] = (
    Arm(
        "sf1-main",
        "load, queries, mutations, refresh, merge size, metadata planning, "
        "selectivity, projection",
        (1,),
        (
            ("sf1-load", f"load {ALL} --overwrite"),
            ("sf1-load", f"validate {ALL}"),
            ("sf1-load", f"storage {ALL} --phase baseline"),
            ("sf1-load", "analyze --expected-repetitions 1"),
            ("sf1-query", f"query {ALL} --repetitions 5 --warmups 1 --cache-state both"),
            ("sf1-query", "analyze --expected-repetitions 5"),
            ("sf1-mutations", f"mutate {ALL} {MERGE}"),
            ("sf1-mutations", f"mutate {ALL} --operation rf1 --batch-number 1"),
            ("sf1-mutations", f"mutate {ALL} --operation rf2 --batch-number 1"),
            ("sf1-mutations", f"storage {ALL} --phase after-mutation"),
            ("sf1-mutations", "analyze --expected-repetitions 1"),
            (
                "sf1-refresh",
                f"experiment --name incremental-refresh {SWEEP} --steps 5 --compact-after-step 3",
            ),
            ("sf1-refresh", "analyze --expected-repetitions 3"),
            ("sf1-merge-size", f"experiment --name merge-size {ALL} --fractions 0.001,0.01,0.1"),
            ("sf1-merge-size", "analyze --expected-repetitions 1"),
            (
                "sf1-metadata-planning",
                f"experiment --name metadata-planning {ALL} --file-counts 8,32,128 "
                "--repetitions 3 --warmups 1",
            ),
            ("sf1-metadata-planning", "analyze --expected-repetitions 3"),
            # metadata-planning leaves lineitem in its last layout; reload it.
            ("sf1-reload", f"load {ALL} --overwrite"),
            ("sf1-reload", f"storage {ALL} --phase baseline-restored"),
            ("sf1-reload", "analyze --expected-repetitions 1"),
            ("sf1-selectivity", f"experiment --name selectivity {ALL} --repetitions 5 --warmups 1"),
            ("sf1-selectivity", "analyze --expected-repetitions 5"),
            ("sf1-projection", f"experiment --name projection {ALL} --repetitions 5 --warmups 1"),
            ("sf1-projection", "analyze --expected-repetitions 5"),
        ),
    ),
    Arm(
        "sf10-anchor",
        "SF=10 load and Q1/Q6/Q18, warm and cold",
        (10,),
        (
            ("sf10-load", "load --format all --scale-factor 10 --overwrite"),
            ("sf10-load", "validate --format all --scale-factor 10"),
            ("sf10-load", "storage --format all --scale-factor 10 --phase baseline"),
            ("sf10-load", "analyze --expected-repetitions 1"),
            ("sf10-anchor", f"query --format all --scale-factor 10 {COLD}"),
            ("sf10-anchor", "analyze --expected-repetitions 5"),
        ),
    ),
    Arm(
        "sf1-selectivity",
        "selectivity repeated on an empty warehouse",
        (1,),
        (
            ("sf1c-load", f"load {ALL} --overwrite"),
            ("sf1c-load", f"storage {ALL} --phase baseline"),
            ("sf1c-load", "analyze --expected-repetitions 1"),
            (
                "sf1c-selectivity",
                f"experiment --name selectivity {ALL} --repetitions 5 --warmups 1",
            ),
            ("sf1c-selectivity", "analyze --expected-repetitions 5"),
        ),
    ),
    Arm(
        "sf1-sweeps",
        "file size, shuffle partitions, adaptive execution, vectorized reads",
        (1,),
        (
            ("sf1r-load", f"load {ALL} --overwrite"),
            ("sf1r-load", f"storage {ALL} --phase baseline"),
            ("sf1r-load", "analyze --expected-repetitions 1"),
            (
                "sf1r-sweep-file-size",
                f"sweep --knob target_file_size --values 32,128,512 {SWEEP}",
            ),
            ("sf1r-sweep-file-size", "analyze --expected-repetitions 3"),
            ("sf1r-sweep-shuffle", f"sweep --knob shuffle_partitions {SWEEP}"),
            ("sf1r-sweep-shuffle", "analyze --expected-repetitions 3"),
            ("sf1r-sweep-aqe", f"sweep --knob adaptive_query_execution {SWEEP}"),
            ("sf1r-sweep-aqe", "analyze --expected-repetitions 3"),
            ("sf1r-sweep-vectorized", f"sweep --knob vectorized_reads {SWEEP}"),
            ("sf1r-sweep-vectorized", "analyze --expected-repetitions 3"),
        ),
    ),
    Arm(
        "mor-load",
        "merge-on-read load and 1% merge",
        (1,),
        (
            ("sf1r-mor-load", f"load {MOR} --overwrite"),
            ("sf1r-mor-load", f"mutate {MOR} {MERGE}"),
            ("sf1r-mor-load", f"storage {MOR} --phase after-mutation"),
            ("sf1r-mor-load", "analyze --expected-repetitions 1"),
        ),
    ),
    Arm(
        "mor-query-mode",
        "snapshot versus read-optimized reads after a merge",
        (1,),
        (
            ("sf1q-mor-load", f"load {MOR} --overwrite"),
            ("sf1q-mor-load", f"mutate {MOR} {MERGE}"),
            ("sf1q-mor-load", f"storage {MOR} --phase after-mutation"),
            ("sf1q-mor-load", "analyze --expected-repetitions 1"),
            ("sf1q-query-mode", f"experiment --name query-mode {MOR} --repetitions 5 --warmups 1"),
            ("sf1q-query-mode", "analyze --expected-repetitions 5"),
        ),
    ),
    Arm(
        "mor-maintenance",
        "merge-on-read compaction and merge size",
        (1,),
        (
            ("sf1m-r3-mor-maint", f"load {MOR} --overwrite"),
            ("sf1m-r3-mor-maint", f"mutate {MOR} {MERGE} --experiment maintenance"),
            ("sf1m-r3-mor-maint", f"storage {MOR} --phase after-mutation"),
            ("sf1m-r3-mor-maint", f"compact {MOR} --table lineitem"),
            ("sf1m-r3-mor-maint", f"storage {MOR} --phase after-maintenance"),
            ("sf1m-r3-mor-maint", "analyze --expected-repetitions 1"),
            # merge-size resets and reloads lineitem itself before each fraction.
            (
                "sf1m-r2-merge-size-mor",
                f"experiment --name merge-size {MOR} --fractions 0.001,0.01,0.1",
            ),
            ("sf1m-r2-merge-size-mor", "analyze --expected-repetitions 1"),
        ),
    ),
    Arm(
        "cow-maintenance",
        "copy-on-write mutations, compaction and expiry",
        (1,),
        (
            ("sf1m-r2-cow-maint", f"load {COW} --overwrite"),
            ("sf1m-r2-cow-maint", f"mutate {COW} {MERGE} --experiment maintenance"),
            (
                "sf1m-r2-cow-maint",
                f"mutate {COW} --operation rf1 --batch-number 1 --experiment maintenance",
            ),
            (
                "sf1m-r2-cow-maint",
                f"mutate {COW} --operation rf2 --batch-number 1 --experiment maintenance",
            ),
            ("sf1m-r2-cow-maint", f"storage {COW} --phase after-mutation"),
            ("sf1m-r2-cow-maint", f"compact {COW} --table lineitem"),
            ("sf1m-r2-cow-maint", f"expire {COW} --table lineitem --retention-hours 168"),
            ("sf1m-r2-cow-maint", f"storage {COW} --phase after-maintenance"),
            ("sf1m-r2-cow-maint", "analyze --expected-repetitions 1"),
        ),
    ),
    # Recorded with the small Spark sizing of .env.example, not with
    # .env.measurement.example, so it is a separate default-off choice.
    Arm(
        "cold-protocol",
        "cold versus warm check; recorded with the .env.example sizing",
        (1, 10),
        (
            ("cold-sf1-setup", f"load {ALL} --overwrite"),
            ("cold-sf1-v2", f"query {ALL} {COLD}"),
            ("cold-sf1-v2", "analyze --expected-repetitions 5"),
            ("cold-sf10-v2", "load --format all --scale-factor 10 --overwrite"),
            ("cold-sf10-v2", "validate --format all --scale-factor 10"),
            ("cold-sf10-v2", "storage --format all --scale-factor 10"),
            ("cold-sf10-v2", f"query --format all --scale-factor 10 {COLD}"),
            ("cold-sf10-v2", "analyze --expected-repetitions 5"),
        ),
    ),
)
SEPARATE_ARMS = ("cold-protocol",)


def cli_arguments(run_id: str, arguments: str) -> list[str]:
    return ["--config", CONFIG, *arguments.split(), "--run-id", run_id]


def _run(command: list[str]) -> None:
    print(f"\n$ {' '.join(command)}", flush=True)
    environment = {**os.environ, "PYTHONPATH": str(REPO / "src")}
    # Without cAdvisor the CPU and memory fields of every record stay empty.
    environment.setdefault("COMPOSE_PROFILES", "container-metrics")
    code = subprocess.run(command, cwd=REPO, env=environment, check=False).returncode
    if code:
        raise CampaignError(f"exit code {code}: {' '.join(command)}")


def _secchibench(*arguments: str) -> None:
    _run([sys.executable, "-m", "secchibench", *arguments])


def archive_event_logs(label: str) -> None:
    """Copy the Spark event logs out of their volume before it is deleted."""
    listed = subprocess.run(
        ["docker", "compose", "ps", "-q", "spark-history"],
        cwd=REPO, text=True, capture_output=True, check=False,
    )
    if listed.returncode:
        raise CampaignError(f"could not inspect the stack: {listed.stderr.strip()}")
    if not listed.stdout.strip():
        print("no running spark-history container; no event logs to archive")
        return
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    target = REPO / "results" / "_spark-events" / f"{stamp}-{label}"
    target.mkdir(parents=True)
    _run(["docker", "compose", "cp", "spark-history:/opt/spark/events/.", str(target)])


def reset_warehouse(label: str) -> None:
    archive_event_logs(label)
    _run(["docker", "compose", "down", "-v"])
    _secchibench("--config", CONFIG, "start")


def check_ready(arms: list[Arm]) -> None:
    """Refuse to start when records would be unusable or a run ID is taken."""
    problems = []
    status = subprocess.run(
        ["git", "status", "--porcelain"], cwd=REPO, text=True, capture_output=True, check=False
    )
    if status.returncode or status.stdout.strip():
        problems.append("the Git working tree is not clean; commit your changes first")
    if not (REPO / ".env").is_file():
        problems.append("no .env file; copy .env.measurement.example to .env")
    for scale in sorted({scale for arm in arms for scale in arm.scale_factors}):
        data = REPO / "data" / "canonical" / f"sf-{scale}"
        if not (data / "generation-manifest.json").is_file():
            problems.append(f"no source data for SF={scale}; see docs/REPRODUCING.md")
        elif scale == 1 and not (data / "refresh" / "delete.1").is_file():
            problems.append("SF=1 data lacks refresh set 1; regenerate with --refresh-sets 1")
    for arm in arms:
        for run_id in arm.run_ids:
            if (REPO / "results" / run_id).exists():
                problems.append(f"results/{run_id} already exists; run IDs are never reused")
    if problems:
        raise CampaignError("not ready:\n  - " + "\n  - ".join(problems))


def run_arms(arms: list[Arm], cooldown_minutes: float) -> None:
    check_ready(arms)
    for index, arm in enumerate(arms):
        if index and cooldown_minutes:
            print(f"cooling down for {cooldown_minutes:g} minutes", flush=True)
            time.sleep(cooldown_minutes * 60)
        print(f"\n=== {arm.name}: {arm.description}", flush=True)
        reset_warehouse(f"before-{arm.name}")
        for run_id, arguments in arm.steps:
            _secchibench(*cli_arguments(run_id, arguments))
    archive_event_logs("final")


def print_plan(arms: list[Arm]) -> None:
    for arm in arms:
        print(f"\n# {arm.name}: {arm.description}")
        print("docker compose down -v")
        print(f"secchibench --config {CONFIG} start")
        for run_id, arguments in arm.steps:
            print("secchibench " + " ".join(cli_arguments(run_id, arguments)))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    names = [arm.name for arm in ARMS]
    parser.add_argument(
        "--arm", action="append", choices=names,
        help="arm to run, repeatable (default: all except cold-protocol)",
    )
    parser.add_argument("--execute", action="store_true", help="run instead of printing")
    parser.add_argument("--confirm", help=f'must be "{CONFIRMATION}" with --execute')
    parser.add_argument("--cooldown-minutes", type=float, default=15.0)
    args = parser.parse_args(argv)
    chosen = args.arm or [name for name in names if name not in SEPARATE_ARMS]
    arms = [arm for arm in ARMS if arm.name in chosen]
    if not args.execute:
        print_plan(arms)
        return 0
    if args.confirm != CONFIRMATION:
        parser.error(f'--execute deletes Docker volumes and needs --confirm "{CONFIRMATION}"')
    try:
        run_arms(arms, args.cooldown_minutes)
    except CampaignError as exc:
        print(f"campaign stopped: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
