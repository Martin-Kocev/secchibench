"""Deterministic cross-format correctness checks."""

from __future__ import annotations

import dataclasses
import datetime as dt
import decimal
import hashlib
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from typing import Any


def _canonical(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Non-finite floating-point result cannot be hashed")
        return format(value, ".17g")
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, (dt.date, dt.datetime, dt.time)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, Mapping):
        return {str(key): _canonical(item) for key, item in sorted(value.items())}
    if hasattr(value, "asDict"):
        return _canonical(value.asDict(recursive=True))
    if isinstance(value, Sequence):
        return [_canonical(item) for item in value]
    return str(value)


def result_hash(rows: Iterable[Any], *, sort_rows: bool = True) -> str:
    encoded = [
        json.dumps(_canonical(row), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        for row in rows
    ]
    if sort_rows:
        encoded.sort()
    digest = hashlib.sha256()
    for row in encoded:
        digest.update(row.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


@dataclasses.dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    expected: Any
    actual: Any
    detail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def compare_counts(expected: Mapping[str, int], actual: Mapping[str, int]) -> list[Check]:
    return [
        Check(
            name=f"row_count:{table}",
            passed=actual.get(table) == count,
            expected=count,
            actual=actual.get(table),
        )
        for table, count in expected.items()
    ]


def compare_query_hashes(hashes_by_format: Mapping[str, Mapping[str, str]]) -> list[Check]:
    checks: list[Check] = []
    query_ids = sorted({query for values in hashes_by_format.values() for query in values})
    for query_id in query_ids:
        values = {
            table_format: hashes.get(query_id)
            for table_format, hashes in hashes_by_format.items()
        }
        present = [value for value in values.values() if value is not None]
        passed = len(present) == len(values) and len(set(present)) == 1
        checks.append(
            Check(
                name=f"query_hash:{query_id}",
                passed=passed,
                expected="identical SHA-256 across formats",
                actual=values,
            )
        )
    return checks


def mutation_check(
    *,
    before_count: int,
    after_count: int,
    inserted: int = 0,
    deleted: int = 0,
    duplicate_keys: int = 0,
) -> list[Check]:
    expected_after = before_count + inserted - deleted
    return [
        Check("mutation_row_count", after_count == expected_after, expected_after, after_count),
        Check("duplicate_business_keys", duplicate_keys == 0, 0, duplicate_keys),
    ]


def refresh_correctness(
    *,
    operation: str,
    before_counts: Mapping[str, int],
    after_counts: Mapping[str, int],
    expected_changes: Mapping[str, int],
    distinct_keys: Mapping[str, int],
    orphan_lineitem_count: int = 0,
) -> dict[str, Any]:
    """Build an auditable correctness payload for a two-table refresh.

    RF1 adds rows and RF2 removes rows.  The expected change comes from the
    refresh input, while the actual change is derived from the observed table
    cardinalities after the timed mutation has completed.  Keeping both values
    makes a partial or no-op refresh visible in the record.
    """
    if operation not in {"rf1", "rf2"}:
        raise ValueError(f"Unsupported refresh operation: {operation!r}")
    direction = 1 if operation == "rf1" else -1
    tables: dict[str, dict[str, Any]] = {}
    for table, expected_change in expected_changes.items():
        before = before_counts[table]
        after = after_counts[table]
        actual_change = (after - before) if direction == 1 else (before - after)
        expected_after = before + direction * expected_change
        unique = distinct_keys.get(table)
        table_passed = after == expected_after and unique == after
        tables[table] = {
            "before_count": before,
            "expected_changed_count": expected_change,
            "actual_changed_count": actual_change,
            "expected_after_count": expected_after,
            "actual_after_count": after,
            "distinct_business_keys": unique,
            "passed": table_passed,
        }

    actual_rows_changed = sum(
        int(table_check["actual_changed_count"]) for table_check in tables.values()
    )
    orphan_check_passed = operation == "rf1" or orphan_lineitem_count == 0
    return {
        "operation": operation,
        "tables": tables,
        "orphan_lineitem_count": orphan_lineitem_count,
        "orphan_lineitem_check_passed": orphan_check_passed,
        "actual_rows_changed": actual_rows_changed,
        "passed": all(table_check["passed"] for table_check in tables.values())
        and orphan_check_passed,
    }


def require_valid(checks: Iterable[Check]) -> None:
    failed = [check for check in checks if not check.passed]
    if failed:
        rendered = "; ".join(
            f"{check.name}: expected {check.expected!r}, got {check.actual!r}" for check in failed
        )
        raise RuntimeError(f"Correctness validation failed: {rendered}")
