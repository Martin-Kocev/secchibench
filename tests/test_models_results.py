from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from secchibench.models import OperationRecord, validate_record
from secchibench.results import ResultError, ResultStore, read_jsonl


class ModelAndResultTests(unittest.TestCase):
    def _record(self) -> OperationRecord:
        record = OperationRecord.create(
            run_id="test-run",
            operation="query",
            profile="development",
            publication_eligible=False,
            scale_factor=1.0,
            format="parquet",
        )
        record.wall_time_ms = 10.0
        record.finish()
        return record

    def test_record_validates(self) -> None:
        self.assertEqual(validate_record(self._record().as_dict()), [])

    def test_store_is_append_only_and_manifest_is_immutable(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "test-run")
            store.initialize({"profile": "development"})
            with self.assertRaises(ResultError):
                store.initialize({"profile": "development"})
            store.append(self._record())
            store.append(self._record())
            records = read_jsonl(store.raw_dir / "operations.jsonl")
            self.assertEqual(len(records), 2)
            csv_lines = (store.raw_dir / "operations.csv").read_text().splitlines()
            self.assertEqual(len(csv_lines), 3)

    def test_invocations_are_appended_without_touching_the_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "run")
            store.initialize({"profile": "measurement", "publication_eligible": True})
            manifest_before = (store.run_dir / "manifest.json").read_text(encoding="utf-8")

            store.record_invocation(
                {"command": "load", "profile": "measurement", "publication_eligible": True}
            )
            store.record_invocation(
                {"command": "query", "profile": "measurement", "publication_eligible": True}
            )

            entries = read_jsonl(store.run_dir / "invocations.jsonl", validate=False)
            self.assertEqual([entry["command"] for entry in entries], ["load", "query"])
            self.assertTrue(all(entry["recorded_at_utc"] for entry in entries))
            self.assertEqual(
                (store.run_dir / "manifest.json").read_text(encoding="utf-8"),
                manifest_before,
            )

    def test_invalid_jsonl_reports_line(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "raw.jsonl"
            path.write_text(json.dumps({"schema_version": 1}) + "\n")
            with self.assertRaisesRegex(ResultError, ":1:"):
                read_jsonl(path)

    def test_measurement_profile_validates(self) -> None:
        record = OperationRecord.create(
            run_id="test-run",
            operation="query",
            profile="measurement",
            publication_eligible=True,
            scale_factor=1.0,
            format="parquet",
        )
        record.finish()
        self.assertEqual(validate_record(record.as_dict()), [])

    def test_new_metrics_round_trip_with_schema_column_order(self) -> None:
        import dataclasses

        record = OperationRecord.create(
            run_id="test-run",
            operation="query",
            profile="development",
            publication_eligible=False,
            scale_factor=1.0,
            format="iceberg",
            query_id="Q1",
            bytes_scanned=1572864,
            files_scanned=3,
            partitions_scanned=2,
            spark_task_count=4,
            spark_stage_count=2,
            executor_cpu_time_ms=2900.0,
            shuffle_read_bytes=3072,
            shuffle_write_bytes=768,
            spill_bytes=3072,
            gc_time_ms=32,
            failed_tasks=0,
            task_retries=1,
            avg_cpu_percent=150.0,
            peak_cpu_percent=250.0,
            avg_memory_bytes=750000000,
            peak_memory_bytes=800000000,
            disk_read_bytes=8192,
            disk_write_bytes=1400,
            network_receive_bytes=2100,
            network_transmit_bytes=600,
            thermal_throttling_observed=False,
            instrumentation={"spark_event_log": {"source": "unit-test"}},
        )
        record.finish()
        expected_order = [field.name for field in dataclasses.fields(OperationRecord)]
        self.assertEqual(list(record.as_dict()), expected_order)
        with tempfile.TemporaryDirectory() as directory:
            store = ResultStore(Path(directory), "test-run")
            store.initialize({"profile": "development"})
            store.append(record)
            records = read_jsonl(store.raw_dir / "operations.jsonl")
            self.assertEqual(len(records), 1)
            restored = records[0]
            self.assertEqual(restored["bytes_scanned"], 1572864)
            self.assertEqual(restored["spark_task_count"], 4)
            self.assertEqual(restored["avg_cpu_percent"], 150.0)
            self.assertIs(restored["thermal_throttling_observed"], False)
            header = (store.raw_dir / "operations.csv").read_text().splitlines()[0]
            self.assertEqual(header.split(","), expected_order)


if __name__ == "__main__":
    unittest.main()
