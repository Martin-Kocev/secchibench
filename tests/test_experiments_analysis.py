from __future__ import annotations

import contextlib
import io
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from secchibench.analysis import aggregate, analyze_run
from secchibench.experiments import (
    dedicated_cold_schedule,
    missing_repetitions,
    query_schedule,
    rotated_order,
)
from secchibench.models import OperationRecord
from secchibench.results import ResultStore


class ExperimentAnalysisTests(unittest.TestCase):
    @staticmethod
    def _experiment_args(name: str, **overrides: object) -> SimpleNamespace:
        values: dict[str, object] = {
            "name": name,
            "warmups": 0,
            "fractions": "0.001,0.01,0.1",
            "steps": 3,
            "compact_after_step": None,
            "formats": ["iceberg"],
            "run_id": "orchestration-test",
            "scale_factor": 0.01,
        }
        values.update(overrides)
        return SimpleNamespace(**values)

    @staticmethod
    def _unsupported_query_mode_records() -> list[OperationRecord]:
        from secchibench.spark_jobs import driver

        class FakeSpark:
            def stop(self) -> None:
                pass

        class FakeFrame:
            def where(self, predicate: str) -> FakeFrame:
                return self

            def select(self, *columns: str) -> FakeFrame:
                return self

        class FakeAdapter:
            supports_read_optimized = False

            def read(self, spark: object, table: str, *, read_mode: str) -> FakeFrame:
                return FakeFrame()

        class FakeStore:
            def __init__(self) -> None:
                self.records: list[OperationRecord] = []

            def append(self, record: OperationRecord) -> None:
                self.records.append(record)

        args = SimpleNamespace(
            name="query-mode",
            formats=["iceberg"],
            warmups=0,
            repetitions=1,
            run_id="query-mode-unsupported",
            scale_factor=1.0,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="copy-on-write",
        )
        store = FakeStore()
        with (
            patch.object(driver, "_spark", return_value=FakeSpark()),
            patch.object(driver, "_store", return_value=store),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(driver, "new_event_cursor", return_value=object()),
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    project=SimpleNamespace(
                        profile="measurement", publication_profile=True
                    )
                ),
            ),
            patch.object(
                driver,
                "_direct_frame_record",
                return_value=SimpleNamespace(status="success"),
            ),
        ):
            status = driver.analytical_experiment(args)

        if status != 0:
            raise AssertionError(f"analytical_experiment returned {status}")
        return store.records

    def test_query_mode_unsupported_record_uses_warm_cache_state(self) -> None:
        records = self._unsupported_query_mode_records()

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].status, "unsupported")
        self.assertEqual(records[0].read_mode, "read-optimized")
        self.assertEqual(records[0].cache_state, "warm")

    def test_query_mode_driver_records_form_one_excluded_gate_cell(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        unsupported = self._unsupported_query_mode_records()[0].as_dict()
        hudi = {
            **unsupported,
            "operation_id": "hudi-success",
            "format": "hudi",
            "status": "success",
            "valid": True,
            "result_hash": "same",
            "error": None,
        }

        gates = _build_cross_format_query_gates(
            [unsupported, hudi], ["iceberg", "hudi"]
        )

        self.assertEqual(len(gates), 1)
        gate = gates[0]
        self.assertEqual(gate["cache_state"], "warm")
        self.assertEqual(gate["expected_formats"], ["hudi"])
        self.assertIn("iceberg", gate["excluded_formats"])
        self.assertFalse(gate["comparison_performed"])
        self.assertIn("skipped", gate["error"])

    def test_merge_size_preparation_skips_formats_without_merge_on_read(self) -> None:
        from secchibench.spark_jobs import driver

        events: list[tuple[str, object, object]] = []

        class FakeAdapter:
            name = "delta"
            supports_mutations = True
            supports_merge_on_read = False

            def reset(self, spark: object, table: str) -> None:
                events.append(("reset", spark, table))

            def load(self, spark: object, table: str, frame: object, *, overwrite: bool) -> None:
                events.append(("load", table, frame))

        args = SimpleNamespace(
            formats=["delta"],
            scale_factor=1.0,
            table_mode="merge-on-read",
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
        )
        with (
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    storage=SimpleNamespace(source_uri="source")
                ),
            ),
            patch.object(driver, "source_dataset_uri", return_value="source-at-1"),
            patch.object(driver, "read_tbl", return_value=object()),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
        ):
            states, errors = driver._prepare_merge_size_baseline(args, object(), 0.01)

        self.assertEqual(errors, {})
        self.assertEqual(
            states,
            {"delta": "not-applicable:delta-merge-on-read-unsupported"},
        )
        self.assertEqual(events, [])

    def test_merge_on_read_mutation_is_recorded_unsupported_with_treatment_fields(self) -> None:
        from secchibench.spark_jobs import driver

        class FakeMeasurement:
            def __init__(self, spark: object, cursor: object) -> None:
                pass

            def start(self) -> None:
                pass

            def stop(self) -> None:
                pass

            def open_event_window(self) -> None:
                raise AssertionError("unsupported MoR format must not start measurement")

            def __enter__(self) -> FakeMeasurement:
                return self

            def __exit__(self, *args: object) -> None:
                pass

            def attach(self, record: OperationRecord) -> None:
                pass

        class FakeAdapter:
            name = "delta"
            supports_mutations = True
            supports_merge_on_read = False

            def prepare_mutation(self, spark: object, table: str) -> None:
                raise AssertionError("unsupported MoR format must not prepare a mutation")

        class FakeStore:
            def __init__(self) -> None:
                self.records: list[OperationRecord] = []

            def append(self, record: OperationRecord) -> None:
                self.records.append(record)

        args = SimpleNamespace(
            run_id="merge-size-mor-unsupported",
            operation="merge",
            formats=["delta"],
            table="lineitem",
            experiment="merge-size",
            fraction=0.01,
            batch_number=1,
            scale_factor=1.0,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="merge-on-read",
        )
        store = FakeStore()
        with (
            patch.object(driver, "_store", return_value=store),
            patch.object(driver, "spark_environment", return_value={}),
            patch.object(driver, "new_event_cursor", return_value=object()),
            patch.object(driver, "OperationMeasurement", FakeMeasurement),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    project=SimpleNamespace(
                        profile="measurement", publication_profile=True
                    )
                ),
            ),
        ):
            status = driver.mutate_action(args, spark=object())

        self.assertEqual(status, 0)
        self.assertEqual(len(store.records), 1)
        record = store.records[0]
        self.assertEqual(record.status, "unsupported")
        self.assertIn("merge-on-read", record.error or "")
        self.assertEqual(record.experiment, "merge-size")
        self.assertEqual(record.workload_id, "merge-lineitem")
        self.assertEqual(record.table, "lineitem")
        self.assertEqual(record.selectivity_requested, 0.01)
        self.assertEqual(record.table_mode, "merge-on-read")

    def test_file_count_list_parsing(self) -> None:
        from secchibench.experiments import parse_file_count_list

        self.assertEqual(parse_file_count_list("2, 8,32"), (2, 8, 32))
        with self.assertRaisesRegex(ValueError, "Invalid file count list"):
            parse_file_count_list("2, many, 32")
        for value in ("0,8", "-1,8"):
            with self.subTest(value=value), self.assertRaisesRegex(
                ValueError, "File counts must be positive integers"
            ):
                parse_file_count_list(value)

    def test_metadata_planning_groups_by_achieved_file_count(self) -> None:
        records = []
        for requested, achieved, duration in (
            (2, 4, 10.0),
            (8, 4, 12.0),
            (32, 8, 20.0),
        ):
            record = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="development",
                publication_eligible=False,
                scale_factor=0.01,
                format="parquet",
                query_id="single-row",
                experiment="metadata-planning",
                repetition=1,
                cache_state="warm",
                requested_file_count=requested,
                achieved_file_count=achieved,
            )
            record.wall_time_ms = duration
            record.finish()
            records.append(record.as_dict())

        summaries = aggregate(records)

        self.assertEqual(len(summaries), 2)
        self.assertEqual(
            sorted(row["achieved_file_count"] for row in summaries),
            [4, 8],
        )
        self.assertEqual(
            sorted(record["requested_file_count"] for record in records),
            [2, 8, 32],
        )

    def test_unmeasured_metadata_file_count_is_invalid(self) -> None:
        from secchibench.spark_jobs import driver

        record = OperationRecord.create(
            run_id="run",
            operation="storage",
            profile="development",
            publication_eligible=False,
            scale_factor=0.01,
            format="parquet",
            experiment="metadata-planning",
        )

        measured = driver._apply_file_count_measurement(record, 32, {})

        self.assertFalse(measured)
        self.assertEqual(record.requested_file_count, 32)
        self.assertIsNone(record.achieved_file_count)
        self.assertEqual(record.status, "invalid")
        self.assertFalse(record.valid)
        self.assertIn("physical data-file count", record.error or "")

    def test_metadata_planning_records_distinct_planning_and_execution_times(self) -> None:
        from secchibench.spark_jobs import driver

        class FakeMeasurement:
            def __init__(self, spark: object, cursor: object) -> None:
                pass

            def __enter__(self) -> FakeMeasurement:
                return self

            def __exit__(self, *args: object) -> None:
                pass

            def open_event_window(self) -> None:
                pass

            def close_event_window(self) -> None:
                pass

            def attach(self, record: OperationRecord) -> None:
                pass

        class FakeStore:
            def __init__(self) -> None:
                self.records: list[OperationRecord] = []

            def append(self, record: OperationRecord) -> None:
                self.records.append(record)

        args = SimpleNamespace(
            run_id="run",
            scale_factor=0.01,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="copy-on-write",
            seed=42,
        )
        store = FakeStore()
        with (
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    project=SimpleNamespace(
                        profile="development", publication_profile=False
                    )
                ),
            ),
            patch.object(driver, "OperationMeasurement", FakeMeasurement),
            patch.object(
                driver,
                "timed_collect",
                return_value=(
                    [(1, 1)],
                    3.5,
                    7.25,
                    "hash",
                    {"planning_method": "test"},
                    {"files_scanned": 4, "partitions_scanned": None},
                ),
            ),
        ):
            record = driver._direct_frame_record(
                args,
                object(),
                store,
                "parquet",
                object(),
                experiment="metadata-planning",
                workload_id="planning-files-2-single-row",
                query_id="single-row",
                repetition=1,
                warmup=False,
                requested_file_count=2,
                achieved_file_count=4,
            )

        self.assertEqual(record.planning_time_ms, 3.5)
        self.assertEqual(record.execution_time_ms, 7.25)
        self.assertNotEqual(record.planning_time_ms, record.execution_time_ms)
        self.assertEqual(record.requested_file_count, 2)
        self.assertEqual(record.achieved_file_count, 4)

    def test_metadata_planning_materializes_one_variant_at_a_time(self) -> None:
        from secchibench.spark_jobs import driver

        events: list[tuple[object, ...]] = []
        query_calls: list[dict[str, object]] = []

        class FakeFrame:
            def repartitionByRange(self, count: int, column: str) -> FakeFrame:
                events.append(("repartitionByRange", count, column))
                return self

            def sortWithinPartitions(self, column: str) -> FakeFrame:
                events.append(("sortWithinPartitions", column))
                return self

            def where(self, predicate: str) -> FakeFrame:
                events.append(("where", predicate))
                return self

            def select(self, *columns: str) -> FakeFrame:
                events.append(("select", columns))
                return self

        class FakeAdapter:
            name = "parquet"

            def reset(self, spark: object, table: str) -> None:
                events.append(("reset", table))
                raise driver.UnsupportedOperation("explicit parquet reset")

            def load(self, spark: object, table: str, frame: object, *, overwrite: bool) -> None:
                events.append(("load", table, overwrite))

            def read(self, spark: object, table: str, *, read_mode: str) -> FakeFrame:
                events.append(("read", table, read_mode))
                return FakeFrame()

            def release_session_resources(self, spark: object) -> None:
                events.append(("release",))

            def storage_path(self, table: str) -> str:
                return "s3a://warehouse/lineitem"

        class FakeStore:
            def __init__(self) -> None:
                self.records: list[OperationRecord] = []

            def append(self, record: OperationRecord) -> None:
                self.records.append(record)

        class FakeCatalog:
            def clearCache(self) -> None:
                events.append(("clearCache",))

        args = SimpleNamespace(
            run_id="metadata-materialization",
            scale_factor=0.01,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="copy-on-write",
            seed=42,
            formats=("parquet",),
            warmups=0,
            repetitions=1,
        )
        store = FakeStore()

        def fake_direct(*call_args: object, **kwargs: object) -> SimpleNamespace:
            query_calls.append(kwargs)
            return SimpleNamespace(status="success")

        with (
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    storage=SimpleNamespace(source_uri="source"),
                    project=SimpleNamespace(
                        profile="development", publication_profile=False
                    ),
                ),
            ),
            patch.object(driver, "source_dataset_uri", return_value="source-at-0.01"),
            patch.object(driver, "read_tbl", return_value=FakeFrame()),
            patch.object(driver, "spark_environment", return_value={}),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(
                driver,
                "hadoop_file_statistics",
                side_effect=(
                    {"files_written": 2},
                    {"files_written": 8},
                ),
            ),
            patch.object(driver, "attach_operation_metrics"),
            patch.object(driver, "_direct_frame_record", side_effect=fake_direct),
        ):
            spark = SimpleNamespace(catalog=FakeCatalog())
            # The driver prints one progress line per materialised variant; keep
            # it out of the test runner's output.
            with contextlib.redirect_stdout(io.StringIO()):
                status = driver._metadata_planning_experiment(
                    args, spark, store, object(), (2, 8)
                )

        self.assertEqual(status, 0)
        self.assertEqual(
            [event[1] for event in events if event[0] == "repartitionByRange"],
            [2, 8],
        )
        self.assertEqual(
            [event[2] for event in events if event[0] == "load"],
            [True, True],
        )
        self.assertEqual(
            [(record.requested_file_count, record.achieved_file_count) for record in store.records],
            [(2, 2), (8, 8)],
        )
        self.assertEqual(len(query_calls), 4)
        self.assertEqual(
            [
                (
                    call["query_id"],
                    call["requested_file_count"],
                    call["achieved_file_count"],
                )
                for call in query_calls
            ],
            [
                ("single-row", 2, 2),
                ("zone-map-range", 2, 2),
                ("single-row", 8, 8),
                ("zone-map-range", 8, 8),
            ],
        )

    def test_merge_size_resets_and_reloads_before_each_fraction(self) -> None:
        from secchibench.spark_jobs import driver

        events: list[tuple[object, ...]] = []

        class FakeAdapter:
            supports_mutations = True

            def reset(self, spark: object, table: str) -> None:
                events.append(("reset", table))

            def load(self, spark: object, table: str, frame: object, *, overwrite: bool) -> None:
                events.append(("reload", table, frame, overwrite))

        class FakeSpark:
            def __init__(self) -> None:
                self.stop_count = 0

            def stop(self) -> None:
                self.stop_count += 1

        spark = FakeSpark()

        def fake_mutate(value: SimpleNamespace, *, spark: object | None = None) -> int:
            events.append(("merge", value.fraction, value.baseline_state["iceberg"], spark))
            return 0

        args = self._experiment_args("merge-size")
        with (
            patch.object(driver, "_spark", return_value=spark),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    storage=SimpleNamespace(source_uri="source")
                ),
            ),
            patch.object(driver, "source_dataset_uri", return_value="source-at-0.01"),
            patch.object(driver, "read_tbl", return_value="canonical-frame"),
            patch.object(driver, "mutate_action", side_effect=fake_mutate),
        ):
            status = driver.experiment_action(args)

        self.assertEqual(status, 0)
        self.assertEqual(spark.stop_count, 1)
        self.assertEqual(
            [event[0] for event in events],
            ["reset", "reload", "merge", "reset", "reload", "merge", "reset", "reload", "merge"],
        )
        self.assertEqual(
            [event[1] for event in events if event[0] == "merge"],
            [0.001, 0.01, 0.1],
        )
        self.assertTrue(all(event[3] is False for event in events if event[0] == "reload"))
        self.assertTrue(
            all(
                str(event[2]).startswith("fresh-canonical-lineitem:merge-size-fraction=")
                for event in events
                if event[0] == "merge"
            )
        )

    def test_incremental_refresh_does_not_reset_between_steps(self) -> None:
        from secchibench.spark_jobs import driver

        events: list[tuple[object, ...]] = []

        class FakeAdapter:
            supports_mutations = True

            def reset(self, spark: object, table: str) -> None:
                events.append(("reset", table))

            def load(self, spark: object, table: str, frame: object, *, overwrite: bool) -> None:
                events.append(("reload", table))

        class FakeSpark:
            def stop(self) -> None:
                pass

        def fake_mutate(value: SimpleNamespace, *, spark: object | None = None) -> int:
            events.append(("merge", value.batch_number, spark))
            return 0

        def fake_queries(
            value: SimpleNamespace, *, experiment: str, spark: object | None = None
        ) -> int:
            events.append(("query", experiment, spark))
            return 0

        def fake_maintenance(
            value: SimpleNamespace,
            operation: str,
            *,
            spark: object | None = None,
        ) -> int:
            events.append(("maintenance", operation, spark))
            return 0

        args = self._experiment_args("incremental-refresh", compact_after_step=2)
        with (
            patch.object(driver, "_spark", return_value=FakeSpark()),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(driver, "mutate_action", side_effect=fake_mutate),
            patch.object(driver, "_run_queries", side_effect=fake_queries),
            patch.object(driver, "maintenance_action", side_effect=fake_maintenance),
        ):
            status = driver.experiment_action(args)

        self.assertEqual(status, 0)
        self.assertEqual(
            [event[0] for event in events],
            ["merge", "query", "merge", "query", "maintenance", "merge", "query"],
        )
        self.assertNotIn("reset", [event[0] for event in events])
        self.assertNotIn("reload", [event[0] for event in events])

    def test_experiment_action_uses_one_session_for_multistep_run(self) -> None:
        from secchibench.spark_jobs import driver

        factory_calls: list[str] = []
        child_sessions: list[object] = []

        class FakeSpark:
            def __init__(self) -> None:
                self.stop_count = 0

            def stop(self) -> None:
                self.stop_count += 1

        spark = FakeSpark()

        def factory(value: SimpleNamespace, app_name: str) -> FakeSpark:
            factory_calls.append(app_name)
            return spark

        def fake_mutate(value: SimpleNamespace, *, spark: object | None = None) -> int:
            child_sessions.append(spark)
            return 0

        def fake_queries(
            value: SimpleNamespace, *, experiment: str, spark: object | None = None
        ) -> int:
            child_sessions.append(spark)
            return 0

        args = self._experiment_args("incremental-refresh", compact_after_step=2)
        with (
            patch.object(driver, "mutate_action", side_effect=fake_mutate),
            patch.object(driver, "_run_queries", side_effect=fake_queries),
            patch.object(driver, "maintenance_action", return_value=0),
        ):
            status = driver.experiment_action(args, spark_factory=factory)

        self.assertEqual(status, 0)
        self.assertEqual(factory_calls, ["secchibench-incremental-refresh-orchestration-test"])
        self.assertEqual(len(child_sessions), 6)
        self.assertTrue(all(session is spark for session in child_sessions))
        self.assertEqual(spark.stop_count, 1)

    def test_warm_query_runner_defaults_missing_repetition_number(self) -> None:
        from secchibench.spark_jobs import driver

        class FakeSpark:
            def stop(self) -> None:
                pass

        args = SimpleNamespace(
            cache_state="warm",
            formats=["iceberg"],
            queries=[],
            repetitions=1,
            warmups=0,
            seed=1,
            run_id="warm-query-default",
        )
        with (
            patch.object(driver, "_spark", return_value=FakeSpark()),
            patch.object(driver, "_store"),
            patch.object(driver, "spark_environment", return_value={}),
            patch.object(driver, "new_event_cursor", return_value=object()),
            patch.object(driver, "query_schedule", return_value=[]),
        ):
            status = driver._run_queries(args, experiment="incremental-refresh-step-1")

        self.assertEqual(status, 0)

    def test_merge_size_record_names_its_baseline_state(self) -> None:
        from secchibench.spark_jobs import driver

        class FakeFrame:
            columns = ["l_orderkey", "l_comment"]

            def count(self) -> int:
                return 100

            def select(self, *columns: str) -> FakeFrame:
                return self

            def distinct(self) -> FakeFrame:
                return self

            def createOrReplaceTempView(self, name: str) -> None:
                pass

        class FakeSource(FakeFrame):
            def count(self) -> int:
                return 5

        class FakeAdapter:
            supports_mutations = True

            def sql_target(self, table: str) -> str:
                return table

            def prepare_mutation(self, spark: object, table: str) -> None:
                pass

            def read(self, spark: object, table: str) -> FakeFrame:
                return FakeFrame()

            def merge(self, spark: object, table: str, *source: str | None) -> None:
                pass

        class FakeMeasurement:
            def __init__(self, spark: object, cursor: object) -> None:
                pass

            def start(self) -> FakeMeasurement:
                return self

            def stop(self) -> FakeMeasurement:
                return self

            def open_event_window(self) -> FakeMeasurement:
                return self

            def close_event_window(self) -> FakeMeasurement:
                return self

            def attach(self, record: object) -> None:
                pass

        class FakeStore:
            def __init__(self) -> None:
                self.records: list[object] = []

            def append(self, record: object) -> None:
                self.records.append(record)

        store = FakeStore()
        args = SimpleNamespace(
            fraction=0.01,
            formats=["iceberg"],
            operation="merge",
            table="lineitem",
            run_id="merge-size-record",
            scale_factor=0.01,
            experiment="merge-size",
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="copy-on-write",
            baseline_state="fresh-canonical-lineitem:merge-size-fraction=0.01",
        )
        spark = SimpleNamespace()
        with (
            patch.object(driver, "_store", return_value=store),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(driver, "new_event_cursor", return_value=object()),
            patch.object(
                driver,
                "spark_environment",
                return_value={"spark_application_id": "app-test"},
            ),
            patch.object(driver, "OperationMeasurement", FakeMeasurement),
            patch.object(driver, "_mutation_source", return_value=FakeSource()),
            patch.object(driver, "attach_operation_metrics"),
        ):
            status = driver.mutate_action(args, spark=spark)

        self.assertEqual(status, 0)
        self.assertEqual(len(store.records), 1)
        self.assertEqual(store.records[0].baseline_state, args.baseline_state)
        self.assertEqual(store.records[0].environment["spark_application_id"], "app-test")
        # The merge fraction is the experiment's independent variable; without it
        # in a typed field the analyzer pools every fraction into one group.
        self.assertEqual(store.records[0].selectivity_requested, 0.01)
        self.assertTrue(store.records[0].correctness_checks["passed"])
        self.assertEqual(store.records[0].rows_changed, 5)

    def test_incremental_refresh_merges_are_named_per_step(self) -> None:
        from secchibench.spark_jobs import driver

        merge_experiments: list[str] = []
        maintenance_experiments: list[str] = []

        def fake_mutate(mutation_args: object, *, spark: object = None) -> int:
            merge_experiments.append(mutation_args.experiment)
            return 0

        def fake_maintenance(
            maintenance_args: object, operation: str, *, spark: object = None
        ) -> int:
            maintenance_experiments.append(maintenance_args.experiment)
            return 0

        args = SimpleNamespace(
            name="incremental-refresh",
            fractions="0.01",
            steps=3,
            compact_after_step=2,
            warmups=0,
            run_id="ir-steps",
            formats=["iceberg"],
        )
        with (
            patch.object(driver, "mutate_action", fake_mutate),
            patch.object(driver, "_run_queries", return_value=0),
            patch.object(driver, "maintenance_action", fake_maintenance),
        ):
            status = driver.experiment_action(
                args, spark_factory=lambda *a, **k: SimpleNamespace(stop=lambda: None)
            )

        self.assertEqual(status, 0)
        self.assertEqual(
            merge_experiments,
            [
                "incremental-refresh-step-1",
                "incremental-refresh-step-2",
                "incremental-refresh-step-3",
            ],
        )
        # In-experiment maintenance must be attributable to the step that ran it,
        # or the analyzer pools it with standalone maintenance of the same table.
        self.assertEqual(maintenance_experiments, ["incremental-refresh-step-2"])

    def test_rotation_is_deterministic_and_balanced(self) -> None:
        formats = ["parquet", "iceberg", "delta", "hudi"]
        orders = [rotated_order(formats, repetition, 42) for repetition in range(4)]
        self.assertEqual(len({tuple(order) for order in orders}), 4)
        self.assertEqual(
            orders, [rotated_order(formats, repetition, 42) for repetition in range(4)]
        )

    def test_query_schedule_counts_warmups_and_measurements(self) -> None:
        schedule = query_schedule(
            experiment="baseline",
            formats=["parquet", "delta"],
            queries=[1, 6],
            repetitions=5,
            warmups=1,
            cache_states=["cold", "warm"],
            seed=1,
        )
        self.assertEqual(len(schedule), 6 * 2 * 2 * 2)
        self.assertEqual(sum(spec.warmup for spec in schedule), 8)

    def test_single_repetition_drivers_keep_labels_unique(self) -> None:
        from secchibench.spark_jobs.driver import _repetition_labels

        labels = []
        orders = []
        for repetition in (1, 2, 3):
            schedule = query_schedule(
                experiment="baseline",
                formats=["delta"],
                queries=list(range(1, 23)),
                repetitions=1,
                warmups=2,
                cache_states=["warm"],
                seed=42,
                repetition_start=repetition,
            )
            passes = list(dict.fromkeys((spec.repetition, spec.warmup) for spec in schedule))
            args = SimpleNamespace(repetitions=1, warmups=2, repetition_number=repetition)
            self.assertEqual(passes, _repetition_labels(args))
            labels.extend(passes)
            orders.append(tuple(spec.query_number for spec in schedule if not spec.warmup))
        measured = [label for label in labels if not label[1]]
        self.assertEqual(measured, [(1, False), (2, False), (3, False)])
        self.assertEqual(len(set(labels)), 9)
        self.assertEqual(len(set(orders)), 3)

    def test_concurrency_levels_pair_readers_with_and_without_a_writer(self) -> None:
        from secchibench.experiments import concurrency_levels, parse_reader_count_list

        self.assertEqual(
            concurrency_levels(parse_reader_count_list("0,1,4")),
            ((0, True), (1, False), (1, True), (4, False), (4, True)),
        )
        for value in ("", "-1", "1,1", "x"):
            with self.assertRaises(ValueError):
                parse_reader_count_list(value)

    def test_signature_sum_wraps_like_a_64_bit_integer(self) -> None:
        from secchibench.spark_jobs.driver import _wrap_to_int64

        self.assertEqual(_wrap_to_int64(-5), -5)
        self.assertEqual(_wrap_to_int64(2**63 - 1), 2**63 - 1)
        self.assertEqual(_wrap_to_int64(2**63), -(2**63))
        self.assertEqual(_wrap_to_int64(-(2**63) - 1), 2**63 - 1)
        self.assertIsNone(_wrap_to_int64(None))

    def test_concurrency_gap_covers_every_cell_of_the_gate(self) -> None:
        from secchibench.spark_jobs.driver import _concurrency_level, build_parser

        args = build_parser().parse_args(
            ["experiment", "--run-id", "r", "--formats", "parquet", "--name", "concurrency"]
            + ["--scale-factor", "1"]
            + ["--queries", "1,6", "--passes", "2", "--warmups", "1"]
        )
        parquet = SimpleNamespace(name="parquet", supports_mutations=False)
        records = _concurrency_level(
            args, None, parquet, None, readers=2, writer=True, repetition=2
        )
        self.assertEqual({record.status for record in records}, {"unsupported"})
        reads = [record for record in records if record.operation == "query"]
        cells = {(record.query_id, record.repetition, record.warmup) for record in reads}
        expected = {(query, 2, True) for query in ("Q1", "Q6")}
        expected |= {(query, read, False) for query in ("Q1", "Q6") for read in (5, 6, 7, 8)}
        self.assertEqual(cells, expected)
        self.assertEqual(len(reads), len(cells))

    def test_concurrent_read_of_a_partial_commit_is_invalid(self) -> None:
        from secchibench.models import OperationRecord
        from secchibench.spark_jobs.driver import _mark_inconsistent_reads

        records = []
        for query, digest in (("Q1", "a"), ("Q6", "b"), ("Q1", "a"), ("Q1", "torn")):
            record = OperationRecord.create(
                run_id="r",
                operation="query",
                profile="development",
                publication_eligible=False,
                scale_factor=1.0,
                query_id=query,
                result_hash=digest,
            )
            record.finish()
            records.append(record)
        _mark_inconsistent_reads(records)
        self.assertEqual(
            [record.status for record in records],
            ["success", "success", "success", "invalid"],
        )
        self.assertFalse(records[3].valid)

    def test_repetition_number_requires_a_single_repetition(self) -> None:
        from secchibench.spark_jobs.driver import _repetition_labels

        with self.assertRaises(ValueError):
            _repetition_labels(SimpleNamespace(repetitions=2, warmups=1, repetition_number=2))

    def test_dedicated_cold_schedule_has_one_action_per_reset(self) -> None:
        schedule = dedicated_cold_schedule(
            experiment="baseline",
            formats=["parquet", "delta"],
            queries=[1, 3, 6, 18],
            repetitions=3,
            seed=1,
        )
        self.assertEqual(len(schedule), 2 * 3 * 3)
        self.assertEqual({spec.query_number for spec in schedule}, {1, 6, 18})
        self.assertTrue(all(spec.cache_state == "cold" for spec in schedule))
        self.assertTrue(all(not spec.warmup for spec in schedule))
        self.assertEqual(
            Counter(
                (spec.table_format, spec.query_number, spec.repetition)
                for spec in schedule
            ),
            Counter(
                (table_format, query_number, repetition)
                for table_format in ("parquet", "delta")
                for query_number in (1, 6, 18)
                for repetition in (1, 2, 3)
            ),
        )

    def test_missing_repetitions_detected(self) -> None:
        records = [
            {
                "warmup": False,
                "status": "success",
                "valid": True,
                "experiment": "baseline",
                "format": "parquet",
                "query_id": "Q1",
                "cache_state": "warm",
                "scale_factor": 1,
                "compression": "snappy",
                "partitioning": "none",
                "target_file_size_mb": 128,
                "table_mode": "copy-on-write",
                "repetition": repetition,
            }
            for repetition in (1, 3, 5)
        ]
        missing = missing_repetitions(records, 5)
        self.assertEqual(next(iter(missing.values())), [2, 4])

    def test_missing_repetitions_allows_additional_repetitions(self) -> None:
        records = [
            {
                "warmup": False,
                "status": "success",
                "valid": True,
                "experiment": "baseline",
                "format": "parquet",
                "query_id": "Q1",
                "cache_state": "warm",
                "scale_factor": 1,
                "compression": "snappy",
                "partitioning": "none",
                "target_file_size_mb": 128,
                "table_mode": "copy-on-write",
                "repetition": repetition,
            }
            for repetition in (1, 2, 3, 4, 5)
        ]

        self.assertEqual(missing_repetitions(records, 1), {})

    def test_analysis_excludes_warmup_and_invalid(self) -> None:
        records = [
            {
                "experiment": "baseline",
                "operation": "query",
                "format": "parquet",
                "query_id": "Q1",
                "table": None,
                "scale_factor": 1,
                "cache_state": "warm",
                "compression": "snappy",
                "partitioning": "none",
                "target_file_size_mb": 128,
                "table_mode": "copy-on-write",
                "read_mode": "snapshot",
                "warmup": warmup,
                "status": status,
                "valid": status == "success",
                "wall_time_ms": value,
            }
            for warmup, status, value in (
                (True, "success", 999),
                (False, "success", 10),
                (False, "success", 12),
                (False, "invalid", 1),
            )
        ]
        summaries = aggregate(records)
        self.assertEqual(summaries[0]["count"], 2)
        self.assertEqual(summaries[0]["mean"], 11)

    def test_cold_and_warm_records_are_never_pooled(self) -> None:
        records = []
        for cache_state, base in (("cold", 100.0), ("warm", 10.0)):
            for repetition in (1, 2):
                records.append(
                    {
                        "experiment": "baseline",
                        "operation": "query",
                        "format": "parquet",
                        "query_id": "Q1",
                        "table": None,
                        "scale_factor": 1,
                        "cache_state": cache_state,
                        "compression": "snappy",
                        "partitioning": "none",
                        "target_file_size_mb": 128,
                        "table_mode": "copy-on-write",
                        "read_mode": "snapshot",
                        "warmup": False,
                        "status": "success",
                        "valid": True,
                        "repetition": repetition,
                        "wall_time_ms": base + (0.0 if repetition == 1 else 2.0),
                    }
                )
        summaries = aggregate(records)
        self.assertEqual(len(summaries), 2)
        by_cache = {row["cache_state"]: row for row in summaries}
        self.assertEqual(set(by_cache), {"cold", "warm"})
        self.assertEqual(by_cache["cold"]["count"], 2)
        self.assertEqual(by_cache["warm"]["count"], 2)
        self.assertEqual(by_cache["cold"]["mean"], 101.0)
        self.assertEqual(by_cache["warm"]["mean"], 11.0)

    def test_end_to_end_analysis_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "development", "publication_eligible": False})
            for repetition, duration in enumerate((10.0, 11.0, 12.0), 1):
                record = OperationRecord.create(
                    run_id="run",
                    operation="query",
                    profile="development",
                    publication_eligible=False,
                    scale_factor=1.0,
                    format="parquet",
                    query_id="Q1",
                    experiment="baseline",
                    repetition=repetition,
                    cache_state="warm",
                    compression="snappy",
                    partitioning="none",
                    target_file_size_mb=128,
                    table_mode="copy-on-write",
                    read_mode="snapshot",
                )
                record.wall_time_ms = duration
                record.finish()
                store.append(record)
            report = analyze_run(
                store.run_dir,
                expected_repetitions=3,
                cv_threshold=0.2,
                make_plots=False,
            )
            self.assertEqual(report["summary_group_count"], 1)
            self.assertTrue((store.derived_dir / "tables" / "summary.md").is_file())

    def test_analysis_rejects_manifest_record_label_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "measurement", "publication_eligible": True})
            record = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="development",
                publication_eligible=False,
                scale_factor=1.0,
                format="parquet",
                query_id="Q1",
                experiment="baseline",
                repetition=1,
                cache_state="warm",
            )
            record.wall_time_ms = 10.0
            record.finish()
            store.append(record)

            with self.assertRaisesRegex(RuntimeError, "manifest.*profile"):
                analyze_run(
                    store.run_dir,
                    expected_repetitions=1,
                    cv_threshold=0.2,
                    make_plots=False,
                )
            self.assertFalse((store.derived_dir / "tables" / "summary.csv").exists())


    def test_analysis_rejects_invocation_label_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "measurement", "publication_eligible": True})
            store.record_invocation(
                {"command": "load", "profile": "measurement", "publication_eligible": True}
            )
            store.record_invocation(
                {"command": "query", "profile": "development", "publication_eligible": False}
            )
            record = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="measurement",
                publication_eligible=True,
                scale_factor=1.0,
                format="parquet",
                query_id="Q1",
                experiment="baseline",
                repetition=1,
                cache_state="warm",
            )
            record.wall_time_ms = 10.0
            record.finish()
            store.append(record)

            with self.assertRaisesRegex(RuntimeError, "invocation"):
                analyze_run(
                    store.run_dir,
                    expected_repetitions=1,
                    cv_threshold=0.2,
                    make_plots=False,
                )

    def test_analysis_accepts_a_run_without_an_invocation_log(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "measurement", "publication_eligible": True})
            record = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="measurement",
                publication_eligible=True,
                scale_factor=1.0,
                format="parquet",
                query_id="Q1",
                experiment="baseline",
                repetition=1,
                cache_state="warm",
            )
            record.wall_time_ms = 10.0
            record.finish()
            store.append(record)

            report = analyze_run(
                store.run_dir,
                expected_repetitions=1,
                cv_threshold=0.2,
                make_plots=False,
            )
            self.assertEqual(report["invalid_or_failed_record_count"], 0)

    def test_analysis_ignores_unsupported_records_in_failure_count(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "development", "publication_eligible": False})

            query = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="development",
                publication_eligible=False,
                scale_factor=1.0,
                format="parquet",
                query_id="Q1",
                experiment="baseline",
                repetition=1,
                cache_state="warm",
            )
            query.wall_time_ms = 10.0
            query.finish()
            store.append(query)

            unsupported = OperationRecord.create(
                run_id="run",
                operation="merge",
                profile="development",
                publication_eligible=False,
                scale_factor=1.0,
                format="parquet",
                experiment="merge-size",
            )
            unsupported.finish(status="unsupported", error="not applicable")
            store.append(unsupported)

            report = analyze_run(
                store.run_dir,
                expected_repetitions=1,
                cv_threshold=0.2,
                make_plots=False,
            )
            self.assertEqual(report["invalid_or_failed_record_count"], 0)


    def test_treatment_levels_are_not_pooled_into_one_group(self) -> None:
        records = []
        for fraction, duration in ((0.001, 10.0), (0.1, 90.0)):
            record = OperationRecord.create(
                run_id="run",
                operation="merge",
                profile="development",
                publication_eligible=False,
                scale_factor=0.01,
                format="iceberg",
                table="lineitem",
                experiment="merge-size",
                selectivity_requested=fraction,
            )
            record.wall_time_ms = duration
            record.finish()
            records.append(record.as_dict())

        summaries = aggregate(records)
        self.assertEqual(len(summaries), 2)
        self.assertEqual(
            sorted(row["selectivity_requested"] for row in summaries), [0.001, 0.1]
        )
        self.assertTrue(all(row["count"] == 1 for row in summaries))

    def test_projection_levels_are_not_pooled_into_one_group(self) -> None:
        records = []
        for columns, duration in ((["l_orderkey"], 10.0), (["l_orderkey", "l_partkey"], 20.0)):
            record = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="development",
                publication_eligible=False,
                scale_factor=0.01,
                format="iceberg",
                query_id="Q1",
                experiment="projection",
                repetition=1,
                cache_state="warm",
                projected_columns=columns,
            )
            record.wall_time_ms = duration
            record.finish()
            records.append(record.as_dict())

        summaries = aggregate(records)
        self.assertEqual(len(summaries), 2)
        self.assertEqual(
            sorted(row["projected_columns"] for row in summaries),
            ["l_orderkey", "l_orderkey;l_partkey"],
        )

    def test_analysis_reports_the_unsupported_record_count(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "development", "publication_eligible": False})
            query = OperationRecord.create(
                run_id="run",
                operation="query",
                profile="development",
                publication_eligible=False,
                scale_factor=1.0,
                format="parquet",
                query_id="Q1",
                experiment="baseline",
                repetition=1,
                cache_state="warm",
            )
            query.wall_time_ms = 10.0
            query.finish()
            store.append(query)

            unsupported = OperationRecord.create(
                run_id="run",
                operation="merge",
                profile="development",
                publication_eligible=False,
                scale_factor=1.0,
                format="parquet",
                table="lineitem",
                experiment="merge-size",
            )
            unsupported.finish(status="unsupported", error="parquet mutation unsupported")
            store.append(unsupported)

            report = analyze_run(
                store.run_dir,
                expected_repetitions=1,
                cv_threshold=0.2,
                make_plots=False,
            )
            self.assertEqual(report["invalid_or_failed_record_count"], 0)
            self.assertEqual(report["unsupported_record_count"], 1)

    def test_maintenance_record_keeps_the_adapter_evidence_of_work(self) -> None:
        from secchibench.spark_jobs import driver

        class FakeStore:
            def __init__(self) -> None:
                self.records: list[OperationRecord] = []

            def append(self, record: OperationRecord) -> None:
                self.records.append(record)

        class FakeAdapter:
            def storage_path(self, table: str) -> str:
                return f"s3a://warehouse/hudi/{table}"

            def compact(self, spark: object, table: str) -> dict[str, object]:
                return {"compaction_instants": ["1"], "file_groups_compacted": 2}

        class FakeMeasurement:
            def __init__(self, *args: object) -> None:
                pass

            def __enter__(self) -> FakeMeasurement:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def open_event_window(self) -> None:
                pass

            def close_event_window(self) -> None:
                pass

            def attach(self, record: OperationRecord) -> None:
                pass

        args = SimpleNamespace(
            run_id="maintenance-evidence",
            scale_factor=0.01,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="merge-on-read",
            formats=("hudi",),
            table="lineitem",
        )
        store = FakeStore()
        statistics = {"physical_bytes": 10, "data_bytes": 9, "metadata_bytes": 1}
        with (
            patch.object(driver, "_resolve_spark", return_value=(object(), False)),
            patch.object(driver, "_store", return_value=store),
            patch.object(driver, "spark_environment", return_value={}),
            patch.object(driver, "new_event_cursor", return_value=object()),
            patch.object(driver, "_format_adapter", return_value=FakeAdapter()),
            patch.object(driver, "hadoop_file_statistics", return_value=statistics),
            patch.object(driver, "OperationMeasurement", FakeMeasurement),
            patch.object(
                driver,
                "configuration",
                return_value=SimpleNamespace(
                    project=SimpleNamespace(profile="development", publication_profile=False)
                ),
            ),
        ):
            status = driver.maintenance_action(args, "compact")

        self.assertEqual(status, 0)
        [record] = store.records
        self.assertEqual(record.status, "success")
        self.assertEqual(
            record.instrumentation["maintenance_result"],
            {"compaction_instants": ["1"], "file_groups_compacted": 2},
        )


if __name__ == "__main__":
    unittest.main()
