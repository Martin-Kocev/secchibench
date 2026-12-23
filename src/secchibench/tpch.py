"""TPC-H schema, source-data, and query definitions."""

from __future__ import annotations

import dataclasses
import json
import re
from pathlib import Path
from typing import Any

TABLES = (
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)


@dataclasses.dataclass(frozen=True)
class Column:
    name: str
    spark_type: str
    nullable: bool = False


SCHEMAS: dict[str, tuple[Column, ...]] = {
    "region": (
        Column("r_regionkey", "long"),
        Column("r_name", "string"),
        Column("r_comment", "string", True),
    ),
    "nation": (
        Column("n_nationkey", "long"),
        Column("n_name", "string"),
        Column("n_regionkey", "long"),
        Column("n_comment", "string", True),
    ),
    "supplier": (
        Column("s_suppkey", "long"),
        Column("s_name", "string"),
        Column("s_address", "string"),
        Column("s_nationkey", "long"),
        Column("s_phone", "string"),
        Column("s_acctbal", "decimal(15,2)"),
        Column("s_comment", "string"),
    ),
    "customer": (
        Column("c_custkey", "long"),
        Column("c_name", "string"),
        Column("c_address", "string"),
        Column("c_nationkey", "long"),
        Column("c_phone", "string"),
        Column("c_acctbal", "decimal(15,2)"),
        Column("c_mktsegment", "string"),
        Column("c_comment", "string"),
    ),
    "part": (
        Column("p_partkey", "long"),
        Column("p_name", "string"),
        Column("p_mfgr", "string"),
        Column("p_brand", "string"),
        Column("p_type", "string"),
        Column("p_size", "int"),
        Column("p_container", "string"),
        Column("p_retailprice", "decimal(15,2)"),
        Column("p_comment", "string"),
    ),
    "partsupp": (
        Column("ps_partkey", "long"),
        Column("ps_suppkey", "long"),
        Column("ps_availqty", "int"),
        Column("ps_supplycost", "decimal(15,2)"),
        Column("ps_comment", "string"),
    ),
    "orders": (
        Column("o_orderkey", "long"),
        Column("o_custkey", "long"),
        Column("o_orderstatus", "string"),
        Column("o_totalprice", "decimal(15,2)"),
        Column("o_orderdate", "date"),
        Column("o_orderpriority", "string"),
        Column("o_clerk", "string"),
        Column("o_shippriority", "int"),
        Column("o_comment", "string"),
    ),
    "lineitem": (
        Column("l_orderkey", "long"),
        Column("l_partkey", "long"),
        Column("l_suppkey", "long"),
        Column("l_linenumber", "int"),
        Column("l_quantity", "decimal(15,2)"),
        Column("l_extendedprice", "decimal(15,2)"),
        Column("l_discount", "decimal(15,2)"),
        Column("l_tax", "decimal(15,2)"),
        Column("l_returnflag", "string"),
        Column("l_linestatus", "string"),
        Column("l_shipdate", "date"),
        Column("l_commitdate", "date"),
        Column("l_receiptdate", "date"),
        Column("l_shipinstruct", "string"),
        Column("l_shipmode", "string"),
        Column("l_comment", "string"),
    ),
}

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "region": ("r_regionkey",),
    "nation": ("n_nationkey",),
    "supplier": ("s_suppkey",),
    "customer": ("c_custkey",),
    "part": ("p_partkey",),
    "partsupp": ("ps_partkey", "ps_suppkey"),
    "orders": ("o_orderkey",),
    "lineitem": ("l_orderkey", "l_linenumber"),
}

# Exact dbgen SF=1 values. Fixed-size dimensions stay constant; scalable tables
# provide defensible expectations only for integral scale factors.
SF1_ROW_COUNTS = {
    "region": 5,
    "nation": 25,
    "supplier": 10_000,
    "customer": 150_000,
    "part": 200_000,
    "partsupp": 800_000,
    "orders": 1_500_000,
    "lineitem": 6_001_215,
}


def expected_row_counts(scale_factor: float) -> dict[str, int] | None:
    if scale_factor <= 0:
        raise ValueError("scale factor must be positive")
    if not float(scale_factor).is_integer():
        return None
    factor = int(scale_factor)
    expected = {"region": 5, "nation": 25}
    for table in ("supplier", "customer", "part", "partsupp", "orders"):
        expected[table] = SF1_ROW_COUNTS[table] * factor
    if factor == 1:
        expected["lineitem"] = SF1_ROW_COUNTS["lineitem"]
    return expected


def spark_schema(table: str) -> Any:
    try:
        columns = SCHEMAS[table]
    except KeyError as exc:
        raise ValueError(f"Unknown TPC-H table {table!r}") from exc
    try:
        from pyspark.sql.types import (
            DateType,
            DecimalType,
            IntegerType,
            LongType,
            StringType,
            StructField,
            StructType,
        )
    except ImportError as exc:
        raise RuntimeError("pyspark is required inside the benchmark driver container") from exc
    scalar = {
        "date": DateType(),
        "int": IntegerType(),
        "long": LongType(),
        "string": StringType(),
        "decimal(15,2)": DecimalType(15, 2),
    }
    return StructType(
        [StructField(column.name, scalar[column.spark_type], column.nullable) for column in columns]
    )


def read_tbl(spark: Any, table: str, source_uri: str) -> Any:
    path = f"{source_uri.rstrip('/')}/{table}.tbl"
    return read_tbl_path(spark, table, path)


def read_tbl_path(spark: Any, table: str, path: str) -> Any:
    try:
        from pyspark.sql.types import StringType, StructField
    except ImportError as exc:
        raise RuntimeError("pyspark is required inside the benchmark driver container") from exc
    # TPC-H dbgen emits a required trailing "|" on every record. Spark CSV
    # correctly interprets that terminator as one final empty field, so read it
    # explicitly and remove it instead of accepting malformed or shifted rows.
    source_schema = spark_schema(table).add(
        StructField("_tpch_trailing_delimiter", StringType(), True)
    )
    return (
        spark.read.option("sep", "|")
        .option("mode", "FAILFAST")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(source_schema)
        .csv(path)
        .drop("_tpch_trailing_delimiter")
    )


def read_delete_keys(spark: Any, path: str) -> Any:
    try:
        from pyspark.sql.types import LongType, StringType, StructField, StructType
    except ImportError as exc:
        raise RuntimeError("pyspark is required inside the benchmark driver container") from exc
    return (
        spark.read.option("sep", "|")
        .option("mode", "FAILFAST")
        .schema(
            StructType(
                [
                    StructField("o_orderkey", LongType(), False),
                    StructField("_tpch_trailing_delimiter", StringType(), True),
                ]
            )
        )
        .csv(path)
        .drop("_tpch_trailing_delimiter")
    )


def scale_slug(scale_factor: float) -> str:
    if scale_factor <= 0:
        raise ValueError("scale factor must be positive")
    return format(scale_factor, "g").replace(".", "_")


def source_dataset_uri(source_root_uri: str, scale_factor: float) -> str:
    return f"{source_root_uri.rstrip('/')}/sf-{scale_slug(scale_factor)}"


def query_path(project_root: Path, query_number: int) -> Path:
    if not 1 <= query_number <= 22:
        raise ValueError("TPC-H query number must be between 1 and 22")
    return project_root / "queries" / "tpch" / f"q{query_number:02d}.sql"


_PARAMETER = re.compile(r"\{\{([a-z][a-z0-9_]*)\}\}")


def load_query(
    project_root: Path, query_number: int, parameters: dict[str, str] | None = None
) -> str:
    path = query_path(project_root, query_number)
    try:
        sql = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise ValueError(f"Query file not found: {path}") from exc
    replacements = parameters or {}
    missing = sorted(set(_PARAMETER.findall(sql)) - replacements.keys())
    if missing:
        raise ValueError(f"Missing query parameters for Q{query_number}: {', '.join(missing)}")
    for name, value in replacements.items():
        if not re.fullmatch(r"[A-Za-z0-9_.:+ -]+", value):
            raise ValueError(f"Unsafe query parameter {name}")
        sql = sql.replace("{{" + name + "}}", value)
    return sql.strip().rstrip(";")


def validate_canonical_dataset(dataset_dir: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    for table in TABLES:
        path = dataset_dir / f"{table}.tbl"
        if not path.is_file():
            raise ValueError(f"Canonical TPC-H source is missing {path.name}")
        count = 0
        expected_fields = len(SCHEMAS[table])
        with path.open(encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, 1):
                if not line.endswith("|\n") and not line.endswith("|"):
                    raise ValueError(f"{path}:{line_number}: missing trailing delimiter")
                fields = line.rstrip("\r\n").split("|")
                if fields[-1] != "" or len(fields) - 1 != expected_fields:
                    raise ValueError(
                        f"{path}:{line_number}: expected {expected_fields} fields and trailing |"
                    )
                count += 1
        counts[table] = count
    return counts


def write_generation_manifest(
    path: Path,
    *,
    scale_factor: float,
    seed: int,
    generator_version: str,
    command: list[str],
    row_counts: dict[str, int],
    generated_at_utc: str,
) -> None:
    payload = {
        "schema_version": 1,
        "scale_factor": scale_factor,
        "canonical_seed_identifier": seed,
        "seed_semantics": (
            "Identifier 1 denotes the official dbgen standardized compiled-in "
            "deterministic seed stream; it is not an arbitrary runtime seed"
        ),
        "generator_version": generator_version,
        "command": command,
        "generated_at_utc": generated_at_utc,
        "row_counts": row_counts,
        "immutable_canonical_source": True,
    }
    try:
        with path.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(payload, stream, indent=2, sort_keys=True)
            stream.write("\n")
    except FileExistsError as exc:
        raise ValueError(f"Generation manifest already exists: {path}") from exc
