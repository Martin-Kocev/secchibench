from __future__ import annotations

import re
import unittest

from secchibench.adapters import (
    AdapterContext,
    DeltaAdapter,
    HudiAdapter,
    IcebergAdapter,
    ParquetAdapter,
    UnsupportedOperation,
    adapter_for,
)
from secchibench.spark_jobs.driver import _mutation_source_query


def context(mode: str = "copy-on-write") -> AdapterContext:
    return AdapterContext(
        warehouse_uri="s3a://warehouse/test",
        database="tpch",
        catalog="lakehouse",
        compression="snappy",
        partitioning="none",
        target_file_size_mb=128,
        table_mode=mode,
    )


class AdapterTests(unittest.TestCase):
    def test_hudi_reset_deletes_storage_when_catalog_entry_is_missing(self) -> None:
        class FakePath:
            def __init__(self, value: str) -> None:
                self.value = value

            def getFileSystem(self, configuration: object) -> object:
                return filesystem

        class FakeFileSystem:
            def __init__(self) -> None:
                self.deleted: list[str] = []

            def delete(self, path: FakePath, recursive: bool) -> bool:
                self.deleted.append(path.value)
                return True

        filesystem = FakeFileSystem()

        class FakeSpark:
            def __init__(self) -> None:
                jvm = type("Jvm", (), {})()
                jvm.org = type("Org", (), {})()
                jvm.org.apache = type("Apache", (), {})()
                jvm.org.apache.hadoop = type("Hadoop", (), {})()
                jvm.org.apache.hadoop.fs = type("Fs", (), {})()
                jvm.org.apache.hadoop.fs.Path = FakePath
                self.sparkContext = type("SparkContext", (), {})()
                self.sparkContext._jvm = jvm
                self.sparkContext._jsc = type("Jsc", (), {})()
                self.sparkContext._jsc.hadoopConfiguration = lambda: "configuration"
                self.sql_calls: list[str] = []

            def sql(self, statement: str) -> None:
                self.sql_calls.append(statement)
                raise RuntimeError("AnalysisException: [TABLE_OR_VIEW_NOT_FOUND]")

        spark = FakeSpark()
        HudiAdapter(context()).reset(spark, "lineitem")

        self.assertEqual(len(spark.sql_calls), 1)
        self.assertEqual(filesystem.deleted, ["s3a://warehouse/test/lineitem"])

    def test_hudi_prepares_session_local_catalog_target(self) -> None:
        class FakeSpark:
            def __init__(self) -> None:
                self.sql_calls: list[str] = []

            def sql(self, statement: str) -> None:
                self.sql_calls.append(statement)

        spark = FakeSpark()
        HudiAdapter(context()).prepare_mutation(spark, "lineitem")

        self.assertEqual(
            spark.sql_calls,
            [
                "CREATE DATABASE IF NOT EXISTS tpch",
                "CREATE TABLE IF NOT EXISTS tpch.lineitem USING hudi "
                "LOCATION 's3a://warehouse/test/lineitem'",
            ],
        )

    def test_hudi_releases_cached_filesystems_after_state_change(self) -> None:
        class FakeFileSystem:
            close_count = 0

            @classmethod
            def closeAll(cls) -> None:
                cls.close_count += 1

        jvm = type("Jvm", (), {})()
        jvm.org = type("Org", (), {})()
        jvm.org.apache = type("Apache", (), {})()
        jvm.org.apache.hadoop = type("Hadoop", (), {})()
        jvm.org.apache.hadoop.fs = type("Fs", (), {})()
        jvm.org.apache.hadoop.fs.FileSystem = FakeFileSystem
        spark = type("Spark", (), {})()
        spark.sparkContext = type("SparkContext", (), {})()
        spark.sparkContext._jvm = jvm

        HudiAdapter(context()).release_session_resources(spark)

        self.assertEqual(FakeFileSystem.close_count, 1)

    @staticmethod
    def _hudi_compaction_spark(procedure_rows: list[dict[str, object]]) -> object:
        class FakeResult:
            def __init__(self, rows: list[dict[str, object]]) -> None:
                self.rows = rows

            def collect(self) -> list[dict[str, object]]:
                return self.rows

        class FakeSpark:
            def __init__(self) -> None:
                self.sql_calls: list[str] = []

            def sql(self, statement: str) -> FakeResult:
                self.sql_calls.append(statement)
                return FakeResult(procedure_rows if statement.startswith("CALL") else [])

        return FakeSpark()

    def test_hudi_compact_schedules_and_executes_below_delta_commit_threshold(self) -> None:
        # op => 'run' only executes an already-scheduled plan, and Hudi does not
        # schedule one until hoodie.compact.inline.max.delta.commits (default 5)
        # delta commits exist. Both made the SF=1 MoR compaction a silent no-op.
        spark = self._hudi_compaction_spark(
            [{"timestamp": "20260927131909245", "operation_size": 2, "state": "COMPLETED"}]
        )
        result = HudiAdapter(context("merge-on-read")).compact(spark, "lineitem")

        self.assertEqual(
            spark.sql_calls,
            [
                "CREATE DATABASE IF NOT EXISTS tpch",
                "CREATE TABLE IF NOT EXISTS tpch.lineitem USING hudi "
                "LOCATION 's3a://warehouse/test/lineitem'",
                "CALL run_compaction(table => 'tpch.lineitem', op => 'scheduleandexecute', "
                "options => 'hoodie.compact.inline.max.delta.commits=1')",
            ],
        )
        self.assertEqual(
            result,
            {
                "procedure": "run_compaction(op => 'scheduleandexecute')",
                "compaction_instants": ["20260927131909245"],
                "file_groups_compacted": 2,
            },
        )

    def test_iceberg_compact_reports_rewritten_file_counts(self) -> None:
        spark = self._hudi_compaction_spark(
            [
                {
                    "rewritten_data_files_count": 6,
                    "added_data_files_count": 2,
                    "rewritten_bytes_count": 1000,
                }
            ]
        )
        result = IcebergAdapter(context("merge-on-read")).compact(spark, "lineitem")

        self.assertEqual(
            spark.sql_calls,
            ["CALL lakehouse.system.rewrite_data_files(table => 'tpch.lineitem')"],
        )
        self.assertEqual(
            result,
            {
                "procedure": "rewrite_data_files",
                "rewritten_data_files": 6,
                "added_data_files": 2,
                "rewritten_bytes": 1000,
            },
        )

    def test_delta_compact_reports_optimize_file_counts(self) -> None:
        class FakeSpark:
            def __init__(self) -> None:
                self.sql_calls: list[str] = []

            def sql(self, statement: str) -> object:
                self.sql_calls.append(statement)
                rows = [
                    {
                        "path": "s3a://warehouse/test/lineitem",
                        "metrics": {"numFilesAdded": 1, "numFilesRemoved": 6},
                    }
                ]
                return type("Result", (), {"collect": lambda self: rows})()

        spark = FakeSpark()
        result = DeltaAdapter(context()).compact(spark, "lineitem")

        self.assertEqual(spark.sql_calls, ["OPTIMIZE delta.`s3a://warehouse/test/lineitem`"])
        self.assertEqual(
            result,
            {"procedure": "OPTIMIZE", "files_removed": 6, "files_added": 1},
        )

    def test_hudi_compact_fails_when_no_compaction_was_executed(self) -> None:
        spark = self._hudi_compaction_spark([])

        with self.assertRaisesRegex(RuntimeError, "no compaction"):
            HudiAdapter(context("merge-on-read")).compact(spark, "lineitem")

    def test_hudi_compact_fails_when_a_compaction_did_not_complete(self) -> None:
        spark = self._hudi_compaction_spark(
            [{"timestamp": "1", "operation_size": 2, "state": "INFLIGHT"}]
        )

        with self.assertRaisesRegex(RuntimeError, "did not complete"):
            HudiAdapter(context("merge-on-read")).compact(spark, "lineitem")

    def test_delta_deletes_from_a_key_view_with_merge(self) -> None:
        class FakeSpark:
            def __init__(self) -> None:
                self.sql_calls: list[str] = []

            def sql(self, statement: str) -> None:
                self.sql_calls.append(statement)

        spark = FakeSpark()
        DeltaAdapter(context()).delete_by_key_view(
            spark, "lineitem", "delete_keys", "l_orderkey", "o_orderkey"
        )

        self.assertEqual(
            spark.sql_calls,
            [
                "MERGE INTO delta.`s3a://warehouse/test/lineitem` target "
                "USING delete_keys source ON target.l_orderkey = source.o_orderkey "
                "WHEN MATCHED THEN DELETE"
            ],
        )

    def test_delta_rejects_unsafe_vacuum_retention_as_unsupported(self) -> None:
        with self.assertRaisesRegex(UnsupportedOperation, "below 168 hours"):
            DeltaAdapter(context()).expire(None, "lineitem", 0)

    def test_iceberg_accepts_zero_snapshot_retention(self) -> None:
        class FakeSpark:
            def __init__(self) -> None:
                self.sql_calls: list[str] = []

            def sql(self, statement: str) -> None:
                self.sql_calls.append(statement)

        spark = FakeSpark()
        IcebergAdapter(context()).expire(spark, "lineitem", 0)

        self.assertEqual(len(spark.sql_calls), 1)
        self.assertRegex(
            spark.sql_calls[0],
            re.compile(
                r"^CALL lakehouse\.system\.expire_snapshots\("
                r"table => 'tpch\.lineitem', "
                r"older_than => TIMESTAMP '\d{4}-\d{2}-\d{2} "
                r"\d{2}:\d{2}:\d{2}\.\d{6}'\)$"
            ),
        )

    def test_reset_is_exercised_for_all_adapters(self) -> None:
        class FakePath:
            def __init__(self, value: str) -> None:
                self.value = value

            def getFileSystem(self, configuration: object) -> object:
                return filesystem

        class FakeFileSystem:
            def __init__(self) -> None:
                self.deleted: list[str] = []

            def delete(self, path: FakePath, recursive: bool) -> bool:
                self.deleted.append(path.value)
                return True

        filesystem = FakeFileSystem()

        class FakeSpark:
            def __init__(self) -> None:
                self.sql_calls: list[str] = []
                jvm = type("Jvm", (), {})()
                jvm.org = type("Org", (), {})()
                jvm.org.apache = type("Apache", (), {})()
                jvm.org.apache.hadoop = type("Hadoop", (), {})()
                jvm.org.apache.hadoop.fs = type("Fs", (), {})()
                jvm.org.apache.hadoop.fs.Path = FakePath
                self.sparkContext = type("SparkContext", (), {})()
                self.sparkContext._jvm = jvm
                self.sparkContext._jsc = type("Jsc", (), {})()
                self.sparkContext._jsc.hadoopConfiguration = lambda: "configuration"

            def sql(self, statement: str) -> None:
                self.sql_calls.append(statement)

        spark = FakeSpark()
        with self.assertRaises(UnsupportedOperation):
            ParquetAdapter(context()).reset(spark, "lineitem")

        for format_adapter in (
            IcebergAdapter(context()),
            DeltaAdapter(context()),
            HudiAdapter(context()),
        ):
            format_adapter.reset(spark, "lineitem")

        self.assertEqual(len(spark.sql_calls), 3)
        self.assertIn("PURGE", spark.sql_calls[0])
        self.assertEqual(
            filesystem.deleted,
            [
                "s3a://warehouse/test/tpch/lineitem",
                "s3a://warehouse/test/lineitem",
                "s3a://warehouse/test/lineitem",
            ],
        )

    def test_factory_covers_all_formats(self) -> None:
        self.assertEqual(
            {adapter_for(name, context()).name for name in ("parquet", "iceberg", "delta", "hudi")},
            {"parquet", "iceberg", "delta", "hudi"},
        )

    def test_iceberg_storage_path_includes_namespace(self) -> None:
        self.assertEqual(
            IcebergAdapter(context()).storage_path("orders"),
            "s3a://warehouse/test/tpch/orders",
        )

    def test_parquet_refuses_native_mutation(self) -> None:
        adapter = ParquetAdapter(context())
        with self.assertRaisesRegex(UnsupportedOperation, "no native transactional MERGE"):
            adapter.merge(None, "lineitem", "source")

    def test_merge_reads_the_source_query_instead_of_the_view(self) -> None:
        statements: list[str] = []
        spark = type("Spark", (), {"sql": lambda _self, text: statements.append(text)})()
        adapter = IcebergAdapter(context())
        adapter.merge(spark, "orders", "source")
        query = _mutation_source_query("t", ["o_orderkey", "o_comment"], "orders", 0.01)
        adapter.merge(spark, "orders", "source", query)
        self.assertIn(" USING source source ON ", statements[0])
        self.assertIn(
            " USING (SELECT o_orderkey, concat(o_comment, ' [RF]') AS o_comment FROM t "
            "WHERE pmod(xxhash64(o_orderkey), 1000000) < 10000) source ON ",
            statements[1],
        )

    def test_merge_on_read_capabilities_are_explicit(self) -> None:
        self.assertTrue(IcebergAdapter(context("merge-on-read")).supports_merge_on_read)
        self.assertTrue(HudiAdapter(context("merge-on-read")).supports_read_optimized)

    def test_identifier_injection_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unsafe SQL identifier"):
            ParquetAdapter(context()).sql_target("lineitem; DROP TABLE nation")


if __name__ == "__main__":
    unittest.main()
