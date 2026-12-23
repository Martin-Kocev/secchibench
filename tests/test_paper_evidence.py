from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "python" / "build_paper_evidence.py"
_spec = importlib.util.spec_from_file_location("build_paper_evidence", _SCRIPT)
assert _spec is not None and _spec.loader is not None
evidence = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(evidence)


class SweepLevelTests(unittest.TestCase):
    # Query-side knobs are applied at runtime with spark.conf.set, so neither a
    # record field nor environment.spark_config carries the level; only the
    # experiment name does. Reading the field pooled every level into one row.

    def test_level_comes_from_the_experiment_name(self) -> None:
        record = {"experiment": "sweep-shuffle_partitions-64", "spark_shuffle_partitions": None}
        self.assertEqual(evidence.sweep_level(record, "shuffle_partitions"), "64")

    def test_boolean_levels_are_kept_distinct(self) -> None:
        on = {"experiment": "sweep-adaptive_query_execution-True"}
        off = {"experiment": "sweep-adaptive_query_execution-False"}
        self.assertEqual(evidence.sweep_level(on, "adaptive_query_execution"), "True")
        self.assertEqual(evidence.sweep_level(off, "adaptive_query_execution"), "False")

    def test_record_without_a_level_is_refused_rather_than_pooled(self) -> None:
        with self.assertRaisesRegex(ValueError, "no sweep level"):
            evidence.sweep_level({"experiment": "baseline"}, "vectorized_reads")

    def test_level_for_another_knob_is_refused(self) -> None:
        record = {"experiment": "sweep-vectorized_reads-True"}
        with self.assertRaisesRegex(ValueError, "no sweep level"):
            evidence.sweep_level(record, "shuffle_partitions")


if __name__ == "__main__":
    unittest.main()
