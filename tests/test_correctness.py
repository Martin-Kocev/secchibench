from __future__ import annotations

import datetime as dt
import decimal
import unittest

from secchibench.correctness import (
    compare_query_hashes,
    mutation_check,
    refresh_correctness,
    require_valid,
    result_hash,
)


class CorrectnessTests(unittest.TestCase):
    def test_hash_is_order_independent_and_type_stable(self) -> None:
        first = [
            {"date": dt.date(2026, 1, 1), "value": decimal.Decimal("1.20")},
            {"date": dt.date(2026, 1, 2), "value": None},
        ]
        self.assertEqual(result_hash(first), result_hash(reversed(first)))

    def test_cross_format_hash_mismatch_fails(self) -> None:
        checks = compare_query_hashes(
            {"parquet": {"Q1": "a"}, "iceberg": {"Q1": "b"}}
        )
        self.assertFalse(checks[0].passed)
        with self.assertRaisesRegex(RuntimeError, "Correctness validation failed"):
            require_valid(checks)

    def test_mutation_count_and_duplicates(self) -> None:
        checks = mutation_check(
            before_count=100, after_count=104, inserted=5, deleted=1, duplicate_keys=0
        )
        self.assertTrue(all(check.passed for check in checks))

    def test_rf2_orphan_lineitem_check_fails_when_only_orders_are_deleted(self) -> None:
        checks = refresh_correctness(
            operation="rf2",
            before_counts={"orders": 10, "lineitem": 30},
            after_counts={"orders": 9, "lineitem": 30},
            expected_changes={"orders": 1, "lineitem": 3},
            distinct_keys={"orders": 9, "lineitem": 30},
            orphan_lineitem_count=3,
        )

        self.assertTrue(checks["tables"]["orders"]["passed"])
        self.assertFalse(checks["tables"]["lineitem"]["passed"])
        self.assertFalse(checks["passed"])
        self.assertEqual(checks["actual_rows_changed"], 1)


if __name__ == "__main__":
    unittest.main()
