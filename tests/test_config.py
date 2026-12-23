from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from secchibench.config import ConfigError, load_config


VALID = """
[project]
profile = "development"
results_dir = "results"
data_dir = "data"
compose_file = "docker-compose.yml"
driver_service = "benchmark-driver"
publication_profile = false

[benchmark]
formats = ["parquet", "iceberg", "delta", "hudi"]
queries = [1, 3]
repetitions = 5
warmups = 1
cache_state = "warm"
seed = 7
compression = "snappy"
partitioning = "none"
target_file_size_mb = 128
table_mode = "copy-on-write"
variability_cv_threshold = 0.2

[storage]
source_uri = "file:///data"
parquet_uri = "s3a://warehouse/parquet"
iceberg_uri = "s3a://warehouse/iceberg"
delta_uri = "s3a://warehouse/delta"
hudi_uri = "s3a://warehouse/hudi"
iceberg_catalog = "lakehouse"
database = "tpch"
"""


class ConfigTests(unittest.TestCase):
    def test_loads_and_resolves_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "config.toml"
            path.write_text(VALID, encoding="utf-8")
            config = load_config(path, root=root)
            self.assertEqual(config.benchmark.repetitions, 5)
            self.assertEqual(config.project.results_dir, root / "results")
            self.assertEqual(config.storage.warehouse_uri("hudi"), "s3a://warehouse/hudi")

    def test_rejects_publication_profile_on_development(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "config.toml"
            path.write_text(VALID.replace("publication_profile = false", "publication_profile = true"))
            with self.assertRaisesRegex(ConfigError, "requires"):
                load_config(path, root=root)

    def test_measurement_profile_is_publication_eligible(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "config.toml"
            path.write_text(
                VALID.replace('profile = "development"', 'profile = "measurement"').replace(
                    "publication_profile = false", "publication_profile = true"
                ),
                encoding="utf-8",
            )
            config = load_config(path, root=root)
            self.assertEqual(config.project.profile, "measurement")
            self.assertTrue(config.project.publication_profile)

    def test_rejects_query_out_of_range(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "config.toml"
            path.write_text(VALID.replace("queries = [1, 3]", "queries = [23]"))
            with self.assertRaisesRegex(ConfigError, "between 1 and 22"):
                load_config(path, root=root)


if __name__ == "__main__":
    unittest.main()
