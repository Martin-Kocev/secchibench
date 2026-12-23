"""Run official TPC-H dbgen into an immutable canonical source directory."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from secchibench.models import utc_now
from secchibench.tpch import (
    TABLES,
    scale_slug,
    validate_canonical_dataset,
    write_generation_manifest,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=float, required=True)
    parser.add_argument(
        "--seed",
        type=int,
        choices=(1,),
        required=True,
        help="Canonical dbgen seed-stream identifier (fixed at 1)",
    )
    parser.add_argument("--output-root", type=Path, default=Path("/workspace/data/canonical"))
    parser.add_argument("--refresh-sets", type=int, default=0)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.scale_factor <= 0:
        raise SystemExit("--scale-factor must be positive")
    if args.seed < 0 or args.refresh_sets < 0:
        raise SystemExit("--seed and --refresh-sets must be non-negative")
    if args.seed != 1:
        raise SystemExit(
            "--seed must be 1: this dbgen build uses the TPC-H specification's "
            "compiled-in deterministic seed stream"
        )
    target = args.output_root.resolve() / f"sf-{scale_slug(args.scale_factor)}"
    if target.exists() and not args.overwrite:
        print(json.dumps({"status": "exists", "dataset": str(target)}))
        return 0
    dbgen = Path(os.environ.get("DBGEN_BIN", "/opt/tpch-dbgen/dbgen"))
    if not dbgen.is_file():
        raise SystemExit(f"TPC-H dbgen binary not found: {dbgen}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="secchibench-dbgen-", dir=target.parent) as temporary:
        staging = Path(temporary)
        command = [str(dbgen), "-s", format(args.scale_factor, "g"), "-f"]
        environment = os.environ.copy()
        environment["DSS_PATH"] = str(staging)
        environment["DSS_CONFIG"] = str(dbgen.parent)
        completed = subprocess.run(
            command,
            cwd=dbgen.parent,
            env=environment,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        if completed.returncode:
            raise SystemExit(f"dbgen failed with exit code {completed.returncode}\n{completed.stdout}")
        refresh_commands: list[list[str]] = []
        refresh_root = staging / "refresh"
        for update_number in range(1, args.refresh_sets + 1):
            refresh_root.mkdir(exist_ok=True)
            refresh_command = [
                str(dbgen),
                "-s",
                format(args.scale_factor, "g"),
                "-U",
                str(update_number),
                "-f",
            ]
            refresh_completed = subprocess.run(
                refresh_command,
                cwd=refresh_root,
                env={**environment, "DSS_PATH": str(refresh_root)},
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            if refresh_completed.returncode:
                raise SystemExit(
                    f"dbgen RF batch {update_number} failed with exit code "
                    f"{refresh_completed.returncode}\n{refresh_completed.stdout}"
                )
            refresh_commands.append(refresh_command)
        missing = [table for table in TABLES if not (staging / f"{table}.tbl").is_file()]
        if missing:
            raise SystemExit("dbgen did not produce tables: " + ", ".join(missing))
        row_counts = validate_canonical_dataset(staging)
        write_generation_manifest(
            staging / "generation-manifest.json",
            scale_factor=args.scale_factor,
            seed=args.seed,
            generator_version=os.environ.get("TPCH_DBGEN_VERSION", "unknown"),
            command=command + [item for cmd in refresh_commands for item in cmd],
            row_counts=row_counts,
            generated_at_utc=utc_now(),
        )
        for path in staging.rglob("*"):
            if path.is_file():
                path.chmod(0o444)
        if target.exists():
            shutil.rmtree(target)
        Path(temporary).replace(target)
    print(json.dumps({"status": "generated", "dataset": str(target), "row_counts": row_counts}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
