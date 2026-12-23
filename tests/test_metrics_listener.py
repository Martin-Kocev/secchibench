"""Unit tests for the Spark event-log parser.

No live Spark cluster is required: all tests run against small recorded
event-log fixtures committed under tests/fixtures/spark-events/.
"""

from __future__ import annotations

import unittest
from pathlib import Path

from secchibench.spark_eventlog import SparkEventLogCursor, parse_event_log_lines

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "spark-events"


def _read(name: str) -> list[str]:
    return (FIXTURES / name).read_text(encoding="utf-8").splitlines()


class EventLogParserTests(unittest.TestCase):
    def test_parses_fixture_aggregates(self) -> None:
        metrics = parse_event_log_lines(_read("query-app-1.jsonl"), "app-test-0001")
        self.assertEqual(metrics.spark_task_count, 4)
        self.assertEqual(metrics.spark_stage_count, 2)
        self.assertAlmostEqual(float(metrics.executor_cpu_time_ms or 0.0), 2900.0)
        self.assertEqual(metrics.shuffle_read_bytes, 3072)
        self.assertEqual(metrics.shuffle_write_bytes, 768)
        self.assertEqual(metrics.spill_bytes, 3072)
        self.assertEqual(metrics.gc_time_ms, 32)
        self.assertEqual(metrics.bytes_scanned, 1572864)
        # Spark 3.5 emits no per-task accumulables; scan file and partition
        # counts come from executed-plan leaf metrics instead (covered by
        # ScanLeafMetricsTests and live runs), so the log yields null here.
        self.assertIsNone(metrics.files_scanned)
        self.assertIsNone(metrics.partitions_scanned)
        self.assertEqual(metrics.failed_tasks, 0)
        self.assertEqual(metrics.task_retries, 1)

    def test_accumulable_fallback_yields_max_not_sum(self) -> None:
        # Some Spark builds emit FileSourceScan accumulables on task metrics.
        # They are driver-broadcast values: take the max, never the sum.
        metrics = parse_event_log_lines(_read("query-app-accumulables.jsonl"), "app-test-accum")
        self.assertEqual(metrics.files_scanned, 3)
        self.assertEqual(metrics.partitions_scanned, 2)
        self.assertEqual(metrics.bytes_scanned, 4096)

    def test_missing_metric_yields_none_not_zero(self) -> None:
        metrics = parse_event_log_lines(_read("query-app-missing.jsonl"), "app-test-missing")
        # Counts and CPU/GC are present even in the degraded log.
        self.assertEqual(metrics.spark_task_count, 2)
        self.assertEqual(metrics.spark_stage_count, 1)
        self.assertAlmostEqual(float(metrics.executor_cpu_time_ms or 0.0), 400.0)
        self.assertEqual(metrics.failed_tasks, 1)
        # Everything the log does not report must stay null, never zero.
        self.assertIsNone(metrics.shuffle_read_bytes)
        self.assertIsNone(metrics.shuffle_write_bytes)
        self.assertIsNone(metrics.spill_bytes)
        self.assertIsNone(metrics.bytes_scanned)
        self.assertIsNone(metrics.files_scanned)
        self.assertIsNone(metrics.partitions_scanned)

    def test_application_ids_are_not_mixed(self) -> None:
        combined = _read("query-app-1.jsonl") + _read("other-app-2.jsonl")
        first = parse_event_log_lines(combined, "app-test-0001")
        self.assertEqual(first.spark_task_count, 4)
        self.assertEqual(first.bytes_scanned, 1572864)
        second = parse_event_log_lines(combined, "app-test-0002")
        self.assertEqual(second.spark_task_count, 1)
        self.assertEqual(second.bytes_scanned, 999999999)
        self.assertAlmostEqual(float(second.executor_cpu_time_ms or 0.0), 9000.0)

    def test_unknown_application_id_yields_empty_metrics(self) -> None:
        metrics = parse_event_log_lines(_read("query-app-1.jsonl"), "app-does-not-exist")
        self.assertIsNone(metrics.spark_task_count)
        self.assertIsNone(metrics.bytes_scanned)

    def test_mid_stream_window_needs_assume_app_open(self) -> None:
        # A cursor window starting past ApplicationStart must not silently
        # match nothing: strict gating yields empty, assumed-open attributes.
        lines = [
            line
            for line in _read("query-app-1.jsonl")
            if "SparkListenerApplicationStart" not in line
        ]
        strict = parse_event_log_lines(lines, "app-test-0001")
        self.assertIsNone(strict.spark_task_count)
        assumed = parse_event_log_lines(lines, "app-test-0001", assume_app_open=True)
        self.assertEqual(assumed.spark_task_count, 4)
        self.assertEqual(assumed.bytes_scanned, 1572864)


class ScanLeafMetricsTests(unittest.TestCase):
    def test_sums_scan_leaves_and_records_observed(self) -> None:
        from secchibench.spark_jobs.common import scan_leaf_metrics

        class StubPlan:
            def collectLeaves(self):  # noqa: N802
                return [StubLeaf("FileScan parquet", {"numFiles": 3, "numPartitions": 2}),
                        StubLeaf("FileScan delta", {"numFiles": 5, "numPartitions": 4})]

        class StubLeaf:
            def __init__(self, name, metrics):
                self._name = name
                self._metrics = metrics

            def nodeName(self):  # noqa: N802
                return self._name

            def metrics(self):
                return dict(self._metrics)

        counts, observed = scan_leaf_metrics(StubPlan())
        self.assertEqual(counts, {"files_scanned": 8, "partitions_scanned": 6})
        self.assertEqual(
            observed,
            {
                "FileScan parquet": {"numFiles": 3, "numPartitions": 2},
                "FileScan delta": {"numFiles": 5, "numPartitions": 4},
            },
        )

    def test_unknown_names_stay_visible_but_unmapped(self) -> None:
        from secchibench.spark_jobs.common import scan_leaf_metrics

        class StubPlan:
            def collectLeaves(self):  # noqa: N802
                return [StubLeaf()]

        class StubLeaf:
            def nodeName(self):  # noqa: N802
                return "IcebergScan"

            def metrics(self):
                return {"totalDataManifests": 7}

        counts, observed = scan_leaf_metrics(StubPlan())
        self.assertEqual(counts, {"files_scanned": None, "partitions_scanned": None})
        self.assertEqual(observed["IcebergScan"], {"totalDataManifests": 7})

    def test_broken_plan_yields_none_without_raising(self) -> None:
        from secchibench.spark_jobs.common import scan_leaf_metrics

        class BrokenPlan:
            def collectLeaves(self):  # noqa: N802
                raise RuntimeError("no JVM here")

        counts, observed = scan_leaf_metrics(BrokenPlan())
        self.assertEqual(counts, {"files_scanned": None, "partitions_scanned": None})
        self.assertEqual(observed, {})

    def test_adaptive_wrapper_unwraps_to_final_plan(self) -> None:
        from secchibench.spark_jobs.common import scan_leaf_metrics

        class StubLeaf:
            def nodeName(self):  # noqa: N802
                return "Scan parquet"

            def metrics(self):
                return {"numFiles": 2}

        class StubFinal:
            def collectLeaves(self):  # noqa: N802
                return [StubLeaf()]

        class StubAdaptive:
            def getClass(self):  # noqa: N802
                class Class:
                    def getName(self):  # noqa: N802
                        return (
                            "org.apache.spark.sql.execution.adaptive"
                            ".AdaptiveSparkPlan"
                        )

                return Class()

            def executedPlan(self):  # noqa: N802
                return StubFinal()

            def collectLeaves(self):  # noqa: N802
                return []

        counts, observed = scan_leaf_metrics(StubAdaptive())
        self.assertEqual(counts, {"files_scanned": 2, "partitions_scanned": None})
        self.assertEqual(observed["Scan parquet"], {"numFiles": 2})

    def test_query_stage_placeholder_expands_to_scan(self) -> None:
        from secchibench.spark_jobs.common import scan_leaf_metrics

        class StubLeaf:
            def nodeName(self):  # noqa: N802
                return "Scan parquet"

            def metrics(self):
                return {"numFiles": 4}

        class StubStagePlan:
            def collectLeaves(self):  # noqa: N802
                return [StubLeaf()]

        class StubQueryStage:
            def getClass(self):  # noqa: N802
                class Class:
                    def getName(self):  # noqa: N802
                        return (
                            "org.apache.spark.sql.execution.exchange"
                            ".ShuffleQueryStageExec"
                        )

                return Class()

            def plan(self):
                return StubStagePlan()

        class StubFinal:
            def collectLeaves(self):  # noqa: N802
                return [StubQueryStage()]

        counts, observed = scan_leaf_metrics(StubFinal())
        self.assertEqual(counts, {"files_scanned": 4, "partitions_scanned": None})
        self.assertEqual(observed["Scan parquet"], {"numFiles": 4})

    def test_iceberg_result_data_files_map_to_files_scanned(self) -> None:
        from secchibench.spark_jobs.common import scan_leaf_metrics

        class StubLeaf:
            def nodeName(self):  # noqa: N802
                return "BatchScan lakehouse.tpch.lineitem"

            def metrics(self):
                return {"resultDataFiles": 2, "skippedDataFiles": 0, "numSplits": 2}

        class StubFinal:
            def collectLeaves(self):  # noqa: N802
                return [StubLeaf()]

        counts, observed = scan_leaf_metrics(StubFinal())
        self.assertEqual(counts, {"files_scanned": 2, "partitions_scanned": None})
        self.assertIn("resultDataFiles", observed["BatchScan lakehouse.tpch.lineitem"])

    def test_recorded_connector_shapes(self) -> None:
        # Exact metric dicts recorded from a live smoke
        # run, one per connector node shape. Guards the name mapping against
        # Spark/connector upgrades.
        from secchibench.spark_jobs.common import scan_leaf_metrics

        shapes = {
            "Scan parquet ": {
                "filesSize": 1903304,
                "metadataTime": 5,
                "numFiles": 2,
                "numOutputRows": 60175,
                "scanTime": 2196,
            },
            "Scan HudiFileGroup ": {
                "filesSize": 3665084,
                "metadataTime": 4052,
                "numFiles": 2,
                "numOutputRows": 60175,
                "scanTime": 4422,
            },
            "BatchScan lakehouse.tpch.lineitem": {
                "equalityDeleteFiles": 0,
                "indexedDeleteFiles": 0,
                "numDeletes": 0,
                "numOutputRows": 60175,
                "numSplits": 2,
                "positionalDeleteFiles": 0,
                "resultDataFiles": 2,
                "resultDeleteFiles": 0,
                "scannedDataManifests": 1,
                "scannedDeleteManifests": 0,
                "skippedDataFiles": 0,
                "skippedDataManifests": 0,
                "skippedDeleteFiles": 0,
                "skippedDeleteManifests": 0,
                "totalDataFileSize": 1903201,
                "totalDataManifest": 1,
                "totalDeleteFileSize": 0,
                "totalDeleteManifests": 0,
                "totalPlanningDuration": 2308,
            },
        }

        class StubLeaf:
            def __init__(self, name, metrics):
                self._name = name
                self._metrics = metrics

            def nodeName(self):  # noqa: N802
                return self._name

            def metrics(self):
                return dict(self._metrics)

        class StubFinal:
            def __init__(self, leaves):
                self._leaves = leaves

            def collectLeaves(self):  # noqa: N802
                return self._leaves

        for name, metrics in shapes.items():
            counts, observed = scan_leaf_metrics(StubFinal([StubLeaf(name, metrics)]))
            self.assertEqual(
                counts["files_scanned"], 2, f"files mapping failed for {name}"
            )
            self.assertEqual(observed[name], metrics)


class CursorFlushTests(unittest.TestCase):
    def test_expect_jobs_waits_for_late_flush(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "app-wait-0001.inprogress"
            path.write_text(
                '{"Event": "SparkListenerApplicationStart", "App ID": "app-wait-0001"}\n',
                encoding="utf-8",
            )
            cursor = SparkEventLogCursor(
                event_dir=directory, application_id="app-wait-0001"
            )
            # Simulate the listener flushing one poll late.
            original_read = cursor._read_new_lines
            calls = {"count": 0}

            def delayed_read():
                calls["count"] += 1
                if calls["count"] == 2:
                    with path.open("a", encoding="utf-8") as stream:
                        stream.write(
                            '{"Event": "SparkListenerJobEnd", "Job ID": 0,'
                            ' "Job Result": {"Result": "JobSucceeded"}}\n'
                        )
                return original_read()

            cursor._read_new_lines = delayed_read  # type: ignore[method-assign]
            metrics, _note = cursor.collect_delta(
                timeout_s=5.0, poll_s=0.01, expect_jobs=True
            )
            self.assertEqual(metrics.jobs_observed, 1)

    def test_no_expect_jobs_returns_after_one_pass(self) -> None:
        import tempfile
        import time

        with tempfile.TemporaryDirectory() as directory:
            cursor = SparkEventLogCursor(
                event_dir=directory, application_id="app-absent"
            )
            started = time.monotonic()
            metrics, note = cursor.collect_delta(
                timeout_s=30.0, poll_s=0.05, expect_jobs=False
            )
            self.assertLess(time.monotonic() - started, 10.0)
            self.assertIsNone(metrics.spark_task_count)
            self.assertNotIn("limitation", note)

    def test_mark_excludes_pre_window_jobs(self) -> None:
        # The event window must open at the perf region, so jobs
        # completing before the mark (view registration, source reads) are
        # never attributed to the operation.
        import tempfile

        before = (
            '{"Event": "SparkListenerApplicationStart", "App ID": "app-win-1"}\n'
            '{"Event": "SparkListenerJobStart", "Job ID": 0,'
            ' "Stage IDs": [0], "Submission Time": 100}\n'
            '{"Event": "SparkListenerTaskEnd", "Stage ID": 0,'
            ' "Task End Reason": {"Reason": "Success"},'
            ' "Task Info": {"Task ID": 1, "Attempt": 0},'
            ' "Task Metrics": {"Executor CPU Time": 1000000000,'
            ' "Input Metrics": {"Bytes Read": 77777, "Records Read": 7}}}\n'
            '{"Event": "SparkListenerJobEnd", "Job ID": 0,'
            ' "Job Result": {"Result": "JobSucceeded"}}\n'
        )
        inside = (
            '{"Event": "SparkListenerJobStart", "Job ID": 1,'
            ' "Stage IDs": [1], "Submission Time": 200}\n'
            '{"Event": "SparkListenerTaskEnd", "Stage ID": 1,'
            ' "Task End Reason": {"Reason": "Success"},'
            ' "Task Info": {"Task ID": 2, "Attempt": 0},'
            ' "Task Metrics": {"Executor CPU Time": 2000000000,'
            ' "Input Metrics": {"Bytes Read": 111, "Records Read": 1}}}\n'
            '{"Event": "SparkListenerJobEnd", "Job ID": 1,'
            ' "Job Result": {"Result": "JobSucceeded"}}\n'
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "app-win-1.inprogress"
            path.write_text(before, encoding="utf-8")
            cursor = SparkEventLogCursor(
                event_dir=directory, application_id="app-win-1"
            )
            cursor.mark()
            with path.open("a", encoding="utf-8") as stream:
                stream.write(inside)
            metrics, _note = cursor.collect_delta(
                timeout_s=5.0, poll_s=0.01, expect_jobs=True
            )
            self.assertEqual(metrics.spark_task_count, 1)
            self.assertEqual(metrics.bytes_scanned, 111)
            self.assertAlmostEqual(float(metrics.executor_cpu_time_ms or 0.0), 2000.0)

    def test_repeated_parse_of_fixed_fixture_is_identical(self) -> None:
        # Identical log bytes must aggregate identically, so live
        # variance can be attributed to the engine, never the parser.
        import dataclasses

        lines = _read("query-app-1.jsonl")
        first = parse_event_log_lines(lines, "app-test-0001")
        for _ in range(3):
            again = parse_event_log_lines(list(lines), "app-test-0001")
            self.assertEqual(dataclasses.asdict(again), dataclasses.asdict(first))


class MeasurementWindowTests(unittest.TestCase):
    def _spark(self, app_id: str = "app-win-1"):
        import types

        return types.SimpleNamespace(
            sparkContext=types.SimpleNamespace(applicationId=app_id)
        )

    def test_window_open_close_attributes_only_inside(self) -> None:
        # Jobs outside the explicit window never enter the delta,
        # even though the sampler spans the whole operation.
        import json
        import tempfile

        from secchibench.spark_eventlog import SparkEventLogCursor
        from secchibench.spark_jobs.common import OperationMeasurement

        def job(job_id: int, task_id: int, cpu_ns: int, read: int) -> str:
            events = [
                {
                    "Event": "SparkListenerJobStart",
                    "Job ID": job_id,
                    "Stage IDs": [job_id],
                    "Submission Time": 100,
                },
                {
                    "Event": "SparkListenerTaskEnd",
                    "Stage ID": job_id,
                    "Task End Reason": {"Reason": "Success"},
                    "Task Info": {"Task ID": task_id, "Attempt": 0},
                    "Task Metrics": {
                        "Executor CPU Time": cpu_ns,
                        "Input Metrics": {"Bytes Read": read, "Records Read": 1},
                    },
                },
                {
                    "Event": "SparkListenerJobEnd",
                    "Job ID": job_id,
                    "Job Result": {"Result": "JobSucceeded"},
                },
            ]
            return "".join(json.dumps(event) + "\n" for event in events)

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "app-win-1.inprogress"
            path.write_text(
                '{"Event": "SparkListenerApplicationStart",'
                ' "App ID": "app-win-1"}\n' + job(0, 1, 1000000000, 77777),
                encoding="utf-8",
            )
            cursor = SparkEventLogCursor(
                event_dir=directory, application_id="app-win-1"
            )
            measurement = OperationMeasurement(
                self._spark(), cursor, sample_resources=False
            )
            measurement.open_event_window()
            with path.open("a", encoding="utf-8") as stream:
                stream.write(job(1, 2, 2000000000, 111))
            measurement.close_event_window()
            # Jobs completing after close are a later operation's business.
            with path.open("a", encoding="utf-8") as stream:
                stream.write(job(2, 3, 3000000000, 222))
            self.assertEqual(measurement.spark_metrics.spark_task_count, 1)
            self.assertEqual(measurement.spark_metrics.bytes_scanned, 111)

    def test_stop_without_open_attributes_nothing(self) -> None:
        import tempfile

        from secchibench.spark_eventlog import SparkEventLogCursor
        from secchibench.spark_jobs.common import OperationMeasurement

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "app-win-2.inprogress"
            path.write_text(
                '{"Event": "SparkListenerApplicationStart",'
                ' "App ID": "app-win-2"}\n',
                encoding="utf-8",
            )
            cursor = SparkEventLogCursor(
                event_dir=directory, application_id="app-win-2"
            )
            measurement = OperationMeasurement(
                self._spark("app-win-2"), cursor, sample_resources=False
            )
            measurement.stop()
            self.assertIsNone(measurement.spark_metrics)
            self.assertIn("never opened", measurement.spark_note["limitation"])


class EventLogSettingsTests(unittest.TestCase):
    def test_spark_writes_one_plain_file_per_application(self) -> None:
        # Spark 4 turned rolling and compressed logs on by default; the reader
        # finds neither, and every Spark metric would silently stay null.
        path = Path(__file__).resolve().parents[1] / "conf" / "spark-defaults.conf"
        settings = dict(
            line.split(None, 1)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")
        )
        self.assertEqual(settings["spark.eventLog.rolling.enabled"].strip(), "false")
        self.assertEqual(settings["spark.eventLog.compress"].strip(), "false")


if __name__ == "__main__":
    unittest.main()
