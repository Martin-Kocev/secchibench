"""Configuration loading and validation."""

from __future__ import annotations

import dataclasses
import os
from pathlib import Path
from typing import Any, Mapping

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

FORMATS = ("parquet", "iceberg", "delta", "hudi")
CACHE_STATES = ("warm", "cold", "both")
TABLE_MODES = ("copy-on-write", "merge-on-read")
PROFILES = ("development", "server", "measurement")
# Profiles whose runs may be admitted as evidence. "server" is a dedicated
# machine; "measurement" is a controlled single-operator host such as a laptop
# prepared per docs/REPRODUCING.md. The run manifest always records the
# true hardware, so neither label overstates the environment.
PUBLICATION_PROFILES = ("server", "measurement")


class ConfigError(ValueError):
    """Raised when benchmark configuration is invalid."""


@dataclasses.dataclass(frozen=True)
class ProjectConfig:
    root: Path
    profile: str
    results_dir: Path
    data_dir: Path
    compose_file: Path
    driver_service: str
    publication_profile: bool
    #: Absolute path of the TOML this config was loaded from. Forwarded to the
    #: driver container as SECCHIBENCH_CONFIG so in-driver records carry the same
    #: profile and publication eligibility as the run manifest.
    config_source: Path


@dataclasses.dataclass(frozen=True)
class BenchmarkDefaults:
    formats: tuple[str, ...]
    queries: tuple[int, ...]
    repetitions: int
    warmups: int
    cache_state: str
    seed: int
    compression: str
    partitioning: str
    target_file_size_mb: int
    table_mode: str
    variability_cv_threshold: float


@dataclasses.dataclass(frozen=True)
class StorageConfig:
    source_uri: str
    parquet_uri: str
    iceberg_uri: str
    delta_uri: str
    hudi_uri: str
    iceberg_catalog: str
    database: str

    def warehouse_uri(self, table_format: str) -> str:
        if table_format not in FORMATS:
            raise ConfigError(f"Unknown format {table_format!r}; expected one of {FORMATS}")
        return getattr(self, f"{table_format}_uri")


@dataclasses.dataclass(frozen=True)
class AppConfig:
    project: ProjectConfig
    benchmark: BenchmarkDefaults
    storage: StorageConfig


def _mapping(value: object, section: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigError(f"[{section}] must be a TOML table")
    return value


def _positive_int(value: object, name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ConfigError(f"{name} must be a positive integer")
    return value


def _nonnegative_int(value: object, name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ConfigError(f"{name} must be a non-negative integer")
    return value


def _choice(value: object, name: str, choices: tuple[str, ...]) -> str:
    if not isinstance(value, str) or value not in choices:
        raise ConfigError(f"{name} must be one of {', '.join(choices)}")
    return value


def load_config(path: str | Path | None = None, *, root: Path | None = None) -> AppConfig:
    project_root = (root or Path.cwd()).resolve()
    config_path = Path(path or os.environ.get("SECCHIBENCH_CONFIG", "config/default.toml"))
    if not config_path.is_absolute():
        config_path = project_root / config_path
    try:
        with config_path.open("rb") as stream:
            raw = tomllib.load(stream)
    except FileNotFoundError as exc:
        raise ConfigError(f"Configuration file not found: {config_path}") from exc
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"Invalid TOML in {config_path}: {exc}") from exc

    p = _mapping(raw.get("project"), "project")
    b = _mapping(raw.get("benchmark"), "benchmark")
    s = _mapping(raw.get("storage"), "storage")

    formats_raw = b.get("formats")
    queries_raw = b.get("queries")
    if not isinstance(formats_raw, list) or not formats_raw:
        raise ConfigError("benchmark.formats must be a non-empty array")
    formats = tuple(_choice(value, "benchmark.formats item", FORMATS) for value in formats_raw)
    if len(formats) != len(set(formats)):
        raise ConfigError("benchmark.formats must not contain duplicates")
    if not isinstance(queries_raw, list) or not queries_raw:
        raise ConfigError("benchmark.queries must be a non-empty array")
    queries = tuple(_positive_int(value, "benchmark.queries item") for value in queries_raw)
    if any(query > 22 for query in queries):
        raise ConfigError("TPC-H query numbers must be between 1 and 22")

    profile = _choice(p.get("profile", "development"), "project.profile", PROFILES)
    publication_profile = bool(p.get("publication_profile", False))
    if publication_profile and profile not in PUBLICATION_PROFILES:
        raise ConfigError(
            "publication_profile=true requires project.profile to be one of "
            + ", ".join(PUBLICATION_PROFILES)
        )

    def project_path(key: str, default: str) -> Path:
        environment_key = f"SECCHIBENCH_{key.upper()}"
        raw_path = os.environ.get(environment_key, p.get(key, default))
        if not isinstance(raw_path, str) or not raw_path:
            raise ConfigError(f"project.{key} must be a non-empty path string")
        candidate = Path(raw_path)
        return (candidate if candidate.is_absolute() else project_root / candidate).resolve()

    project = ProjectConfig(
        root=project_root,
        profile=profile,
        results_dir=project_path("results_dir", "results"),
        data_dir=project_path("data_dir", "data"),
        compose_file=project_path("compose_file", "docker-compose.yml"),
        driver_service=str(p.get("driver_service", "benchmark-driver")),
        publication_profile=publication_profile,
        config_source=config_path,
    )
    benchmark = BenchmarkDefaults(
        formats=formats,
        queries=queries,
        repetitions=_positive_int(b.get("repetitions", 5), "benchmark.repetitions"),
        warmups=_nonnegative_int(b.get("warmups", 1), "benchmark.warmups"),
        cache_state=_choice(b.get("cache_state", "warm"), "benchmark.cache_state", CACHE_STATES),
        seed=_nonnegative_int(b.get("seed", 42), "benchmark.seed"),
        compression=str(b.get("compression", "snappy")),
        partitioning=str(b.get("partitioning", "none")),
        target_file_size_mb=_positive_int(
            b.get("target_file_size_mb", 128), "benchmark.target_file_size_mb"
        ),
        table_mode=_choice(
            b.get("table_mode", "copy-on-write"), "benchmark.table_mode", TABLE_MODES
        ),
        variability_cv_threshold=float(b.get("variability_cv_threshold", 0.20)),
    )
    storage_values: dict[str, str] = {}
    for key in (
        "source_uri",
        "parquet_uri",
        "iceberg_uri",
        "delta_uri",
        "hudi_uri",
        "iceberg_catalog",
        "database",
    ):
        value = s.get(key)
        if not isinstance(value, str) or not value:
            raise ConfigError(f"storage.{key} must be a non-empty string")
        storage_values[key] = value
    return AppConfig(project=project, benchmark=benchmark, storage=StorageConfig(**storage_values))


def load_toml_table(path: Path) -> dict[str, Any]:
    try:
        with path.open("rb") as stream:
            value = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ConfigError(f"Cannot load {path}: {exc}") from exc
    return value
