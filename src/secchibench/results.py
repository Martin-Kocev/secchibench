"""Append-only raw results and immutable run manifests."""

from __future__ import annotations

import csv
import dataclasses
import json
import os
import platform
import socket
import subprocess
import threading
from pathlib import Path
from typing import Any, Iterable

from secchibench.models import OperationRecord, utc_now, validate_record

_WRITE_LOCK = threading.Lock()


class ResultError(RuntimeError):
    """Raised for invalid or unsafe result operations."""


def _git_metadata(root: Path) -> dict[str, Any]:
    def git(*args: str) -> str | None:
        completed = subprocess.run(
            ["git", *args],
            cwd=root,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        return completed.stdout.strip() if completed.returncode == 0 else None

    commit = git("rev-parse", "HEAD")
    status = git("status", "--porcelain")
    return {"commit": commit, "dirty": bool(status) if status is not None else None}


def environment_metadata(root: Path) -> dict[str, Any]:
    return {
        "host_id": socket.gethostname(),
        "os": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "git": _git_metadata(root),
    }


@dataclasses.dataclass(frozen=True)
class ResultStore:
    root: Path
    run_id: str

    @property
    def run_dir(self) -> Path:
        return self.root / self.run_id

    @property
    def raw_dir(self) -> Path:
        return self.run_dir / "raw"

    @property
    def derived_dir(self) -> Path:
        return self.run_dir / "derived"

    @property
    def logs_dir(self) -> Path:
        return self.run_dir / "logs"

    def initialize(self, manifest: dict[str, Any]) -> Path:
        for directory in (
            self.raw_dir,
            self.derived_dir / "tables",
            self.derived_dir / "plots",
            self.derived_dir / "plot-data",
            self.logs_dir,
            self.run_dir / "spark-events",
            self.run_dir / "validation",
        ):
            directory.mkdir(parents=True, exist_ok=True)
        manifest_path = self.run_dir / "manifest.json"
        payload = {
            "schema_version": 1,
            "run_id": self.run_id,
            "created_at_utc": utc_now(),
            **manifest,
        }
        try:
            with manifest_path.open("x", encoding="utf-8", newline="\n") as stream:
                json.dump(payload, stream, indent=2, sort_keys=True)
                stream.write("\n")
        except FileExistsError as exc:
            raise ResultError(
                f"Run {self.run_id!r} already exists; choose another --run-id"
            ) from exc
        return manifest_path

    def record_invocation(self, payload: dict[str, Any]) -> Path:
        """Append one command invocation to the run's append-only invocation log.

        `manifest.json` is written once, by the first command that touches a run
        id, so a run id used for several commands records only the first one.
        This log keeps the later invocations auditable without mutating the
        manifest.
        """
        self.run_dir.mkdir(parents=True, exist_ok=True)
        path = self.run_dir / "invocations.jsonl"
        entry = {"recorded_at_utc": utc_now(), **payload}
        with path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(entry, sort_keys=True))
            stream.write("\n")
        return path

    def append(self, record: OperationRecord | dict[str, Any]) -> None:
        value = record.as_dict() if isinstance(record, OperationRecord) else record
        errors = validate_record(value)
        if errors:
            raise ResultError("Invalid operation record: " + "; ".join(errors))
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        jsonl_path = self.raw_dir / "operations.jsonl"
        csv_path = self.raw_dir / "operations.csv"
        with _WRITE_LOCK:
            with jsonl_path.open("a", encoding="utf-8", newline="\n") as stream:
                stream.write(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            flat = {
                key: (
                    json.dumps(item, sort_keys=True, separators=(",", ":"))
                    if isinstance(item, (dict, list))
                    else item
                )
                for key, item in value.items()
            }
            exists = csv_path.exists()
            with csv_path.open("a", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=list(flat))
                if not exists:
                    writer.writeheader()
                writer.writerow(flat)
                stream.flush()
                os.fsync(stream.fileno())


def read_jsonl(path: Path, *, validate: bool = True) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            if not line.strip():
                continue
            try:
                value = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ResultError(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(value, dict):
                raise ResultError(f"{path}:{line_number}: expected JSON object")
            errors = validate_record(value) if validate else []
            if errors:
                raise ResultError(f"{path}:{line_number}: " + "; ".join(errors))
            records.append(value)
    return records


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def write_csv(path: Path, records: Iterable[dict[str, Any]]) -> None:
    rows = list(records)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fields = list(dict.fromkeys(key for row in rows for key in row))
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)
