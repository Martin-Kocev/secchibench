from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from secchibench.tpch import (
    SCHEMAS,
    TABLES,
    expected_row_counts,
    load_query,
    query_path,
    source_dataset_uri,
    validate_canonical_dataset,
    write_generation_manifest,
)


class TpchTests(unittest.TestCase):
    def test_all_table_schemas_and_queries_exist(self) -> None:
        self.assertEqual(set(TABLES), set(SCHEMAS))
        root = Path(__file__).resolve().parents[1]
        for query in range(1, 23):
            self.assertTrue(query_path(root, query).is_file())
            self.assertTrue(load_query(root, query).lower().startswith(("select", "with")))

    def test_expected_counts_are_safe(self) -> None:
        self.assertEqual(expected_row_counts(1.0)["lineitem"], 6_001_215)
        self.assertEqual(expected_row_counts(2.0)["orders"], 3_000_000)
        self.assertNotIn("lineitem", expected_row_counts(2.0))
        self.assertIsNone(expected_row_counts(0.1))

    def test_source_uri_uses_stable_scale_slug(self) -> None:
        self.assertEqual(source_dataset_uri("file:///data/", 0.1), "file:///data/sf-0_1")

    def test_tbl_validation_handles_trailing_delimiter(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for table in TABLES:
                fields = ["1"] * len(SCHEMAS[table])
                (root / f"{table}.tbl").write_text("|".join(fields) + "|\n")
            counts = validate_canonical_dataset(root)
            self.assertTrue(all(count == 1 for count in counts.values()))

    def test_tbl_validation_rejects_missing_trailing_delimiter(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for table in TABLES:
                fields = ["1"] * len(SCHEMAS[table])
                ending = "\n" if table == "region" else "|\n"
                (root / f"{table}.tbl").write_text("|".join(fields) + ending)
            with self.assertRaisesRegex(ValueError, "trailing delimiter"):
                validate_canonical_dataset(root)

    def test_generation_manifest_labels_dbgen_seed_truthfully(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "generation-manifest.json"
            write_generation_manifest(
                path,
                scale_factor=0.01,
                seed=1,
                generator_version="test-commit",
                command=["dbgen", "-s", "0.01"],
                row_counts={"region": 5},
                generated_at_utc="2026-07-28T00:00:00Z",
            )
            payload = path.read_text(encoding="utf-8")
            self.assertIn('"canonical_seed_identifier": 1', payload)
            self.assertIn("compiled-in deterministic seed stream", payload)
            self.assertNotIn('"seed":', payload)


if __name__ == "__main__":
    unittest.main()
