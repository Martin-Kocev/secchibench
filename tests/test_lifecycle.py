from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from secchibench.config import AppConfig, BenchmarkDefaults, ProjectConfig, StorageConfig
from secchibench.lifecycle import SafetyError, compose_command, contained_path, reset_local_paths


def configuration(root: Path) -> AppConfig:
    return AppConfig(
        project=ProjectConfig(
            root=root,
            profile="development",
            results_dir=root / "results",
            data_dir=root / "data",
            compose_file=root / "docker-compose.yml",
            driver_service="benchmark-driver",
            publication_profile=False,
            config_source=root / "config" / "default.toml",
        ),
        benchmark=BenchmarkDefaults(
            formats=("parquet",),
            queries=(1,),
            repetitions=5,
            warmups=1,
            cache_state="warm",
            seed=1,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="copy-on-write",
            variability_cv_threshold=0.2,
        ),
        storage=StorageConfig(
            source_uri="file:///data",
            parquet_uri="s3a://p",
            iceberg_uri="s3a://i",
            delta_uri="s3a://d",
            hudi_uri="s3a://h",
            iceberg_catalog="lakehouse",
            database="tpch",
        ),
    )


class LifecycleTests(unittest.TestCase):
    def test_containment_rejects_root_and_parent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(SafetyError):
                contained_path(root, root)
            with self.assertRaises(SafetyError):
                contained_path(root, root.parent)

    def test_reset_requires_exact_confirmation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = configuration(root)
            config.project.results_dir.mkdir()
            with self.assertRaisesRegex(SafetyError, "requires"):
                reset_local_paths(config, confirmation="yes", include_data=False)
            self.assertTrue(config.project.results_dir.exists())

    def test_reset_removes_only_selected_generated_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = configuration(root)
            config.project.results_dir.mkdir()
            config.project.data_dir.mkdir()
            removed = reset_local_paths(
                config, confirmation="DELETE GENERATED DATA", include_data=False
            )
            self.assertEqual(removed, [config.project.results_dir])
            self.assertFalse(config.project.results_dir.exists())
            self.assertTrue(config.project.data_dir.exists())


class ColdCacheProtocolTests(unittest.TestCase):
    """Fake-runner tests: assert on command tuples, never on Docker."""

    def test_cold_cache_restarts_services_in_order(self) -> None:
        from secchibench.lifecycle import restart_for_cold_cache
        from secchibench.process import CommandResult

        with tempfile.TemporaryDirectory() as directory:
            config = configuration(Path(directory))
            calls: list[tuple[tuple[str, ...], dict[str, object]]] = []
            waits: list[bool] = []

            def fake_compose(
                request_config: AppConfig, *args: str, check: bool = True
            ) -> CommandResult:
                from secchibench.lifecycle import compose_command

                calls.append((compose_command(request_config, *args), {"check": check}))
                return CommandResult(
                    command=compose_command(request_config, *args),
                    returncode=0,
                    output="ok",
                )

            def fake_wait(request_config: AppConfig) -> CommandResult:
                waits.append(True)
                return CommandResult(command=("wait",), returncode=0, output="healthy")

            result = restart_for_cold_cache(
                config, compose_fn=fake_compose, wait_fn=fake_wait
            )
            self.assertEqual(
                [command for command, _ in calls],
                [
                    compose_command(config, "restart", "minio"),
                    compose_command(config, "restart", "spark-worker"),
                ],
            )
            self.assertEqual(
                [kwargs for _, kwargs in calls], [{"check": False}, {"check": False}]
            )
            self.assertEqual(len(waits), 1)
            # Host page cache has no reliable portable clearing path, so even
            # a fully successful restart round stays unverified by design.
            self.assertFalse(result.verified)
            procedure = result.procedure.lower()
            self.assertIn("minio", procedure)
            self.assertIn("spark-worker", procedure)
            self.assertIn("not cleared", procedure)

    def test_cold_cache_restart_failure_does_not_raise(self) -> None:
        from secchibench.lifecycle import restart_for_cold_cache
        from secchibench.process import CommandResult

        with tempfile.TemporaryDirectory() as directory:
            config = configuration(Path(directory))

            def failing_compose(
                request_config: AppConfig, *args: str, check: bool = True
            ) -> CommandResult:
                if "minio" in args:
                    return CommandResult(
                        command=("docker", "compose", *args), returncode=1, output="boom"
                    )
                return CommandResult(
                    command=("docker", "compose", *args), returncode=0, output="ok"
                )

            def fake_wait(request_config: AppConfig) -> CommandResult:
                return CommandResult(command=("wait",), returncode=0, output="healthy")

            result = restart_for_cold_cache(
                config, compose_fn=failing_compose, wait_fn=fake_wait
            )
            self.assertFalse(result.verified)
            self.assertIn("minio", result.procedure.lower())

    def test_warm_path_performs_no_clearing(self) -> None:
        from secchibench.spark_jobs.common import clear_spark_cache

        class FakeCatalog:
            def __init__(self) -> None:
                self.calls = 0

            def clearCache(self) -> None:
                self.calls += 1

        class FakeSpark:
            def __init__(self) -> None:
                self.catalog = FakeCatalog()

        spark = FakeSpark()
        procedure, verified = clear_spark_cache(spark, "warm")
        self.assertEqual(spark.catalog.calls, 0)
        self.assertTrue(verified)
        self.assertIn("no cache clearing", procedure.lower())

    def test_cold_path_clears_sql_cache_but_reports_unverified(self) -> None:
        from secchibench.spark_jobs.common import clear_spark_cache

        class FakeCatalog:
            def __init__(self) -> None:
                self.calls = 0

            def clearCache(self) -> None:
                self.calls += 1

        class FakeSpark:
            def __init__(self) -> None:
                self.catalog = FakeCatalog()

        spark = FakeSpark()
        procedure, verified = clear_spark_cache(spark, "cold")
        self.assertEqual(spark.catalog.calls, 1)
        self.assertFalse(verified)
        text = procedure.lower()
        self.assertIn("spark sql cache cleared", text)
        self.assertIn("not cleared", text)


if __name__ == "__main__":
    unittest.main()
