"""Fair Spark table-format adapter interfaces and implementations."""

from __future__ import annotations

import abc
import dataclasses
import datetime as dt
import re
from typing import Any

from secchibench.tpch import PRIMARY_KEYS


class UnsupportedOperation(RuntimeError):
    """Operation has no semantically equivalent implementation for a format."""


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return value


def _delete_storage_path(spark: Any, path: str) -> None:
    """Delete a path-addressed table through the active Spark Hadoop client."""
    spark_context = spark.sparkContext
    jvm = spark_context._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    hadoop_configuration = spark_context._jsc.hadoopConfiguration()
    filesystem = hadoop_path.getFileSystem(hadoop_configuration)
    filesystem.delete(hadoop_path, True)


@dataclasses.dataclass(frozen=True)
class AdapterContext:
    warehouse_uri: str
    database: str
    catalog: str
    compression: str
    partitioning: str
    target_file_size_mb: int
    table_mode: str

    def table_path(self, table: str) -> str:
        return f"{self.warehouse_uri.rstrip('/')}/{_identifier(table)}"


class FormatAdapter(abc.ABC):
    name: str
    supports_mutations: bool = True
    supports_compaction: bool = True
    supports_expiration: bool = True
    supports_merge_on_read: bool = False
    supports_read_optimized: bool = False

    def __init__(self, context: AdapterContext) -> None:
        self.context = context

    def storage_path(self, table: str) -> str:
        """Return the physical object prefix used for storage inventory."""
        return self.context.table_path(table)

    @abc.abstractmethod
    def load(self, spark: Any, table: str, frame: Any, *, overwrite: bool) -> None:
        raise NotImplementedError

    @abc.abstractmethod
    def read(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> Any:
        raise NotImplementedError

    @abc.abstractmethod
    def register_view(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> None:
        raise NotImplementedError

    @abc.abstractmethod
    def reset(self, spark: Any, table: str) -> None:
        raise NotImplementedError

    def prepare_mutation(self, spark: Any, table: str) -> None:
        """Prepare any session-local catalog state required by a mutation."""
        return None

    def release_session_resources(self, spark: Any) -> None:
        """Release format-specific resources after a state-changing action."""
        return None

    def merge(
        self, spark: Any, table: str, source_view: str, source_query: str | None = None
    ) -> None:
        """Merge the view, or the equivalent query when one is given, into ``table``."""
        if not self.supports_mutations:
            raise UnsupportedOperation("Plain Parquet has no native transactional MERGE")
        keys = PRIMARY_KEYS[table]
        condition = " AND ".join(f"target.{key} = source.{key}" for key in keys)
        target = self.sql_target(table)
        source = f"({source_query})" if source_query else _identifier(source_view)
        spark.sql(
            f"MERGE INTO {target} target USING {source} source "
            f"ON {condition} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )

    def insert(self, spark: Any, table: str, source_view: str) -> None:
        if not self.supports_mutations:
            raise UnsupportedOperation("Plain Parquet has no native transactional insert commit")
        spark.sql(f"INSERT INTO {self.sql_target(table)} SELECT * FROM {_identifier(source_view)}")

    def update(self, spark: Any, table: str, predicate: str, assignments: str) -> None:
        if not self.supports_mutations:
            raise UnsupportedOperation("Plain Parquet has no native transactional UPDATE")
        spark.sql(f"UPDATE {self.sql_target(table)} SET {assignments} WHERE {predicate}")

    def delete(self, spark: Any, table: str, predicate: str) -> None:
        if not self.supports_mutations:
            raise UnsupportedOperation("Plain Parquet has no native transactional DELETE")
        spark.sql(f"DELETE FROM {self.sql_target(table)} WHERE {predicate}")

    def delete_by_key_view(
        self,
        spark: Any,
        table: str,
        source_view: str,
        target_key: str,
        source_key: str,
    ) -> None:
        """Delete target rows matching keys exposed by a temporary view."""
        self.delete(
            spark,
            table,
            f"{_identifier(target_key)} IN "
            f"(SELECT {_identifier(source_key)} FROM {_identifier(source_view)})",
        )

    def compact(self, spark: Any, table: str) -> dict[str, Any] | None:
        """Compact ``table``; may return evidence of the work performed."""
        raise UnsupportedOperation(f"{self.name} compaction is not supported by this adapter")

    def expire(self, spark: Any, table: str, retention_hours: int) -> None:
        raise UnsupportedOperation(f"{self.name} expiration is not supported by this adapter")

    @abc.abstractmethod
    def sql_target(self, table: str) -> str:
        raise NotImplementedError


class ParquetAdapter(FormatAdapter):
    name = "parquet"
    supports_mutations = False
    supports_compaction = False
    supports_expiration = False

    def load(self, spark: Any, table: str, frame: Any, *, overwrite: bool) -> None:
        mode = "overwrite" if overwrite else "errorifexists"
        writer = (
            frame.write.mode(mode)
            .format("parquet")
            .option("compression", self.context.compression)
        )
        if self.context.partitioning != "none":
            writer = writer.partitionBy(_identifier(self.context.partitioning))
        writer.save(self.context.table_path(table))

    def read(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> Any:
        if read_mode != "snapshot":
            raise UnsupportedOperation("Parquet only supports snapshot reads of current files")
        return spark.read.parquet(self.context.table_path(table))

    def register_view(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> None:
        self.read(spark, table, read_mode=read_mode).createOrReplaceTempView(table)

    def reset(self, spark: Any, table: str) -> None:
        raise UnsupportedOperation(
            "Parquet object deletion is performed only by the explicit stack reset lifecycle"
        )

    def sql_target(self, table: str) -> str:
        return f"parquet.`{self.context.table_path(table)}`"


class DeltaAdapter(FormatAdapter):
    name = "delta"

    def load(self, spark: Any, table: str, frame: Any, *, overwrite: bool) -> None:
        mode = "overwrite" if overwrite else "errorifexists"
        writer = (
            frame.write.mode(mode)
            .format("delta")
            .option("compression", self.context.compression)
        )
        if self.context.partitioning != "none":
            writer = writer.partitionBy(_identifier(self.context.partitioning))
        writer.save(self.context.table_path(table))

    def read(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> Any:
        if read_mode != "snapshot":
            raise UnsupportedOperation("Delta baseline exposes snapshot query mode")
        return spark.read.format("delta").load(self.context.table_path(table))

    def register_view(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> None:
        self.read(spark, table, read_mode=read_mode).createOrReplaceTempView(table)

    def reset(self, spark: Any, table: str) -> None:
        spark.sql(f"DROP TABLE IF EXISTS {_identifier(self.context.database)}.{_identifier(table)}")
        _delete_storage_path(spark, self.storage_path(table))

    def delete_by_key_view(
        self,
        spark: Any,
        table: str,
        source_view: str,
        target_key: str,
        source_key: str,
    ) -> None:
        # Delta's DELETE rejects subqueries, while MERGE can express the same
        # key-driven delete without collecting the refresh keys on the driver.
        if not self.supports_mutations:
            raise UnsupportedOperation("Plain Parquet has no native transactional DELETE")
        spark.sql(
            f"MERGE INTO {self.sql_target(table)} target "
            f"USING {_identifier(source_view)} source "
            f"ON target.{_identifier(target_key)} = source.{_identifier(source_key)} "
            "WHEN MATCHED THEN DELETE"
        )

    def compact(self, spark: Any, table: str) -> dict[str, Any]:
        rows = spark.sql(f"OPTIMIZE {self.sql_target(table)}").collect()
        metrics = [row["metrics"] for row in rows]
        return {
            "procedure": "OPTIMIZE",
            "files_removed": sum(int(metric["numFilesRemoved"]) for metric in metrics),
            "files_added": sum(int(metric["numFilesAdded"]) for metric in metrics),
        }

    def expire(self, spark: Any, table: str, retention_hours: int) -> None:
        if retention_hours < 168:
            raise UnsupportedOperation(
                "Delta VACUUM retention below 168 hours is intentionally prohibited"
            )
        spark.sql(f"VACUUM {self.sql_target(table)} RETAIN {retention_hours} HOURS")

    def sql_target(self, table: str) -> str:
        return f"delta.`{self.context.table_path(table)}`"


class IcebergAdapter(FormatAdapter):
    name = "iceberg"
    supports_merge_on_read = True
    supports_read_optimized = False

    def _table_name(self, table: str) -> str:
        return (
            f"{_identifier(self.context.catalog)}."
            f"{_identifier(self.context.database)}.{_identifier(table)}"
        )

    def storage_path(self, table: str) -> str:
        # The REST catalog places namespace/table below its warehouse, unlike
        # the path-addressed Parquet, Delta, and Hudi adapters.
        return (
            f"{self.context.warehouse_uri.rstrip('/')}/"
            f"{_identifier(self.context.database)}/{_identifier(table)}"
        )

    def load(self, spark: Any, table: str, frame: Any, *, overwrite: bool) -> None:
        target = self._table_name(table)
        spark.sql(
            f"CREATE NAMESPACE IF NOT EXISTS {_identifier(self.context.catalog)}."
            f"{_identifier(self.context.database)}"
        )
        if overwrite:
            spark.sql(f"DROP TABLE IF EXISTS {target}")
        writer = (
            frame.writeTo(target)
            .using("iceberg")
            .tableProperty("write.format.default", "parquet")
            .tableProperty("write.parquet.compression-codec", self.context.compression)
            .tableProperty(
                "write.target-file-size-bytes",
                str(self.context.target_file_size_mb * 1024 * 1024),
            )
        )
        mode = self.context.table_mode
        writer = writer.tableProperty(
            "write.delete.mode", "merge-on-read" if mode == "merge-on-read" else "copy-on-write"
        )
        writer = writer.tableProperty(
            "write.update.mode", "merge-on-read" if mode == "merge-on-read" else "copy-on-write"
        )
        writer = writer.tableProperty(
            "write.merge.mode", "merge-on-read" if mode == "merge-on-read" else "copy-on-write"
        )
        if self.context.partitioning != "none":
            writer = writer.partitionedBy(_identifier(self.context.partitioning))
        writer.create()

    def read(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> Any:
        if read_mode not in ("snapshot",):
            raise UnsupportedOperation("Iceberg Spark reads apply delete files in snapshot mode")
        return spark.table(self._table_name(table))

    def register_view(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> None:
        self.read(spark, table, read_mode=read_mode).createOrReplaceTempView(table)

    def reset(self, spark: Any, table: str) -> None:
        spark.sql(f"DROP TABLE IF EXISTS {self._table_name(table)} PURGE")
        # The REST fixture's S3FileIO may fail to delete objects from MinIO
        # because its bulk delete request lacks Content-Md5.  The active
        # Hadoop client performs the same scoped cleanup as the other
        # path-addressed adapters, which keeps sequential file-count variants
        # from accumulating stale Iceberg data files.
        _delete_storage_path(spark, self.storage_path(table))

    def compact(self, spark: Any, table: str) -> dict[str, Any]:
        rows = spark.sql(
            f"CALL {_identifier(self.context.catalog)}.system.rewrite_data_files("
            f"table => '{_identifier(self.context.database)}.{_identifier(table)}')"
        ).collect()
        # Recorded, not enforced: below the default min-input-files (5) a
        # legitimately small table has nothing to rewrite.
        return {
            "procedure": "rewrite_data_files",
            "rewritten_data_files": sum(int(row["rewritten_data_files_count"]) for row in rows),
            "added_data_files": sum(int(row["added_data_files_count"]) for row in rows),
            "rewritten_bytes": sum(int(row["rewritten_bytes_count"]) for row in rows),
        }

    def expire(self, spark: Any, table: str, retention_hours: int) -> None:
        if retention_hours < 0:
            raise ValueError("retention_hours must be non-negative")
        older_than = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=retention_hours)
        timestamp_literal = older_than.strftime("%Y-%m-%d %H:%M:%S.%f")
        spark.sql(
            f"CALL {_identifier(self.context.catalog)}.system.expire_snapshots("
            f"table => '{_identifier(self.context.database)}.{_identifier(table)}', "
            f"older_than => TIMESTAMP '{timestamp_literal}')"
        )

    def sql_target(self, table: str) -> str:
        return self._table_name(table)


class HudiAdapter(FormatAdapter):
    name = "hudi"
    supports_merge_on_read = True
    supports_read_optimized = True

    def _hudi_options(self, table: str) -> dict[str, str]:
        keys = ",".join(PRIMARY_KEYS[table])
        precombine = PRIMARY_KEYS[table][0]
        table_type = "MERGE_ON_READ" if self.context.table_mode == "merge-on-read" else "COPY_ON_WRITE"
        options = {
            "hoodie.table.name": f"tpch_{table}",
            "hoodie.datasource.write.recordkey.field": keys,
            "hoodie.datasource.write.precombine.field": precombine,
            "hoodie.datasource.write.table.type": table_type,
            "hoodie.datasource.write.operation": "bulk_insert",
            "hoodie.parquet.compression.codec": self.context.compression,
            "hoodie.parquet.max.file.size": str(self.context.target_file_size_mb * 1024 * 1024),
        }
        if self.context.partitioning != "none":
            options.update(
                {
                    "hoodie.datasource.write.partitionpath.field": self.context.partitioning,
                    "hoodie.datasource.write.hive_style_partitioning": "true",
                }
            )
        else:
            options["hoodie.datasource.write.keygenerator.class"] = (
                "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
            )
        return options

    def load(self, spark: Any, table: str, frame: Any, *, overwrite: bool) -> None:
        mode = "overwrite" if overwrite else "errorifexists"
        frame.write.format("hudi").options(**self._hudi_options(table)).mode(mode).save(
            self.context.table_path(table)
        )
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {_identifier(self.context.database)}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {_identifier(self.context.database)}."
            f"{_identifier(table)} USING hudi LOCATION '{self.context.table_path(table)}'"
        )

    def read(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> Any:
        if read_mode not in ("snapshot", "read-optimized"):
            raise ValueError("Hudi read mode must be snapshot or read-optimized")
        query_type = "read_optimized" if read_mode == "read-optimized" else "snapshot"
        frame = (
            spark.read.format("hudi")
            .option("hoodie.datasource.query.type", query_type)
            .load(self.context.table_path(table))
        )
        return frame.select(*[column for column in frame.columns if not column.startswith("_hoodie_")])

    def register_view(self, spark: Any, table: str, *, read_mode: str = "snapshot") -> None:
        self.read(spark, table, read_mode=read_mode).createOrReplaceTempView(table)

    def prepare_mutation(self, spark: Any, table: str) -> None:
        # The pinned HoodieCatalog is session-local. Re-register the
        # path-addressed table before SQL MERGE/INSERT/UPDATE/DELETE calls in
        # a fresh driver submission.
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {_identifier(self.context.database)}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {_identifier(self.context.database)}."
            f"{_identifier(table)} USING hudi LOCATION '{self.context.table_path(table)}'"
        )

    def release_session_resources(self, spark: Any) -> None:
        # Hudi's write client can leave cached S3A connections leased after a
        # commit. Close the Hadoop FileSystem cache outside the measured
        # region so the next action can use the same Spark session without
        # blocking on the exhausted S3A connection pool.
        spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.closeAll()

    def reset(self, spark: Any, table: str) -> None:
        try:
            spark.sql(
                f"DROP TABLE IF EXISTS {_identifier(self.context.database)}."
                f"{_identifier(table)}"
            )
        except Exception as exc:  # noqa: BLE001 — Hudi's catalog mis-handles IF EXISTS
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
                raise
        _delete_storage_path(spark, self.storage_path(table))

    def compact(self, spark: Any, table: str) -> dict[str, Any]:
        if self.context.table_mode != "merge-on-read":
            raise UnsupportedOperation("Hudi compaction applies only to merge-on-read tables")
        self.prepare_mutation(spark, table)
        # op => 'run' executes only an already-scheduled plan, and Hudi does
        # not schedule one until hoodie.compact.inline.max.delta.commits
        # (default 5) delta commits exist. Schedule and execute in one call
        # with the threshold at one, so a single merge is compacted.
        rows = spark.sql(
            f"CALL run_compaction(table => '{self.sql_target(table)}', "
            "op => 'scheduleandexecute', "
            "options => 'hoodie.compact.inline.max.delta.commits=1')"
        ).collect()
        if not rows:
            raise RuntimeError(
                "Hudi scheduled no compaction plan; no compaction was executed"
            )
        incomplete = [row["timestamp"] for row in rows if row["state"] != "COMPLETED"]
        if incomplete:
            raise RuntimeError(f"Hudi compaction did not complete for instants {incomplete}")
        return {
            "procedure": "run_compaction(op => 'scheduleandexecute')",
            "compaction_instants": [row["timestamp"] for row in rows],
            "file_groups_compacted": sum(int(row["operation_size"]) for row in rows),
        }

    def expire(self, spark: Any, table: str, retention_hours: int) -> None:
        raise UnsupportedOperation(
            "Hudi cleaning is commit-count based in the pinned baseline; use configured cleaner policy"
        )

    def sql_target(self, table: str) -> str:
        return f"{_identifier(self.context.database)}.{_identifier(table)}"


def adapter_for(name: str, context: AdapterContext) -> FormatAdapter:
    adapters: dict[str, type[FormatAdapter]] = {
        "parquet": ParquetAdapter,
        "iceberg": IcebergAdapter,
        "delta": DeltaAdapter,
        "hudi": HudiAdapter,
    }
    try:
        return adapters[name](context)
    except KeyError as exc:
        raise ValueError(f"Unknown format {name!r}; expected {', '.join(adapters)}") from exc
