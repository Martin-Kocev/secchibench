"""Docker Compose lifecycle and container-driver wrappers."""

from __future__ import annotations

import dataclasses
import json
import os
import shutil
from collections.abc import Callable, Iterable
from pathlib import Path

from secchibench.config import AppConfig
from secchibench.process import CommandResult, run


class SafetyError(RuntimeError):
    """Raised when a lifecycle action cannot be proven safe."""


def compose_command(config: AppConfig, *arguments: str) -> tuple[str, ...]:
    return ("docker", "compose", "-f", str(config.project.compose_file), *arguments)


def ensure_docker() -> None:
    if shutil.which("docker") is None:
        raise RuntimeError("Docker CLI was not found. Install Docker Desktop or Docker Engine.")


def compose(config: AppConfig, *arguments: str, check: bool = True) -> CommandResult:
    ensure_docker()
    return run(
        compose_command(config, *arguments),
        cwd=config.project.root,
        env=os.environ,
        check=check,
    )


def start(config: AppConfig) -> CommandResult:
    return compose(config, "up", "-d", "--wait")


def stop(config: AppConfig) -> CommandResult:
    return compose(config, "down", "--remove-orphans")


def health(config: AppConfig) -> tuple[bool, CommandResult]:
    result = compose(config, "ps", "--format", "json", check=False)
    healthy = result.returncode == 0
    if healthy:
        states: list[dict[str, object]] = []
        for line in result.output.splitlines():
            if line.strip():
                parsed = json.loads(line)
                if isinstance(parsed, dict):
                    states.append(parsed)
        healthy = bool(states) and all(
            item.get("State") == "running"
            and item.get("Health", "healthy") in ("", "healthy")
            for item in states
        )
    return healthy, result


# --- Cold-cache protocol -----------------------------------------------------

#: Services restarted to approximate a cold cache. MinIO first so the Spark
#: worker reconnects after the object store is back. Named volumes persist,
#: so restarts drop only in-memory state. `spark-master` holds no executor
#: cache and `iceberg-rest` is a metadata fixture, so neither is restarted.
COLD_CACHE_SERVICES: tuple[str, ...] = ("minio", "spark-worker")

#: Env var carrying the host-side restart outcome into the driver container
#: so each cold record quotes the actual procedure. Set by the host CLI
#: before cold driver invocations; read in-driver by `clear_spark_cache`.
COLD_CACHE_HOST_PROCEDURE_ENV = "SECCHIBENCH_COLD_CACHE_HOST_PROCEDURE"

#: Why cold records are never reported as verified: dropping the host/VM
#: page cache (`echo 3 > /proc/sys/vm/drop_caches` inside the docker-desktop
#: WSL2 distro) needs privileged distro access from the Windows host and a
#: zero exit code would not prove the cache is cold (see
#: `docs/METRICS.md`), so the portable protocol does not attempt
#: it and says so instead.
HOST_PAGE_CACHE_LIMITATION = (
    "host OS page cache NOT cleared (no reliable portable drop_caches path "
    "on Windows/WSL2 Docker Desktop; a cold-cache claim would be unverified)"
)

#: In-network health probe, resolvable only inside the Compose network, so
#: the host runs it through the driver image rather than directly.
WAIT_FOR_SERVICES_SCRIPT = "/opt/benchmark/bin/wait-for-services.py"


@dataclasses.dataclass(frozen=True)
class ColdCacheResult:
    """Outcome of a host-side cold-cache reset. Never raises to callers."""

    procedure: str
    verified: bool


def _default_cold_cache_wait(config: AppConfig) -> CommandResult:
    """Run the in-network wait script via the driver image (host-safe)."""
    return compose(
        config,
        "run",
        "--rm",
        config.project.driver_service,
        "python",
        WAIT_FOR_SERVICES_SCRIPT,
        "--wait-seconds",
        "120",
        check=False,
    )


def restart_for_cold_cache(
    config: AppConfig,
    *,
    compose_fn: Callable[..., CommandResult] | None = None,
    wait_fn: Callable[[AppConfig], CommandResult] | None = None,
) -> ColdCacheResult:
    """Restart cache-holding services before a cold driver invocation.

    Issues `compose restart` for each of :data:`COLD_CACHE_SERVICES` in
    order through the existing :func:`compose` helper (never raw
    subprocess), then waits for in-network health via
    `scripts/container/wait-for-services.py`. Restart cost lands here —
    between drivers — never inside a measured region.

    The result is honest by construction: ``verified`` is always ``False``
    because the host page cache cannot be portably cleared (see
    :data:`HOST_PAGE_CACHE_LIMITATION`), and any restart or wait failure is
    named in ``procedure`` instead of raising.
    """
    runner = compose_fn if compose_fn is not None else compose
    waiter = wait_fn if wait_fn is not None else _default_cold_cache_wait
    steps: list[str] = []
    failures: list[str] = []
    for service in COLD_CACHE_SERVICES:
        try:
            result = runner(config, "restart", service, check=False)
        except Exception as exc:  # noqa: BLE001 — failure is data, not an error
            failures.append(f"{service} restart raised {type(exc).__name__}: {exc}")
            continue
        if result.returncode == 0:
            steps.append(f"{service} restarted")
        else:
            failures.append(
                f"{service} restart failed "
                f"(exit {result.returncode}: {result.output.strip()})"
            )
    try:
        wait_result = waiter(config)
        wait_returncode = wait_result.returncode
        wait_output = wait_result.output.strip()
    except Exception as exc:  # noqa: BLE001 — failure is data, not an error
        failures.append(f"health wait raised {type(exc).__name__}: {exc}")
    else:
        if wait_returncode == 0:
            steps.append("in-network health probe passed")
        else:
            failures.append(
                "health wait failed "
                f"(exit {wait_returncode}: {wait_output})"
            )
    if steps:
        procedure = "Cold-cache host reset: " + "; ".join(steps)
    else:
        procedure = "Cold-cache host reset attempted"
    procedure += f"; {HOST_PAGE_CACHE_LIMITATION}"
    if failures:
        procedure += "; failures: " + "; ".join(failures)
    procedure += " -> cache_procedure_verified=False"
    return ColdCacheResult(procedure=procedure, verified=False)


def run_driver(
    config: AppConfig,
    module: str,
    arguments: Iterable[str],
    *,
    environment: dict[str, str] | None = None,
) -> CommandResult:
    if not module.startswith("secchibench."):
        raise ValueError("Only secchibench modules may be executed in the driver container")
    environment_arguments: list[str] = []
    for name, value in sorted((environment or {}).items()):
        if not name.startswith("SECCHIBENCH_"):
            raise ValueError("Driver environment names must start with SECCHIBENCH_")
        environment_arguments.extend(("-e", f"{name}={value}"))
    return compose(
        config,
        "run",
        "--rm",
        *environment_arguments,
        config.project.driver_service,
        "python",
        "-m",
        module,
        *arguments,
    )


def contained_path(root: Path, candidate: Path) -> Path:
    resolved_root = root.resolve()
    resolved_candidate = candidate.resolve()
    try:
        resolved_candidate.relative_to(resolved_root)
    except ValueError as exc:
        raise SafetyError(f"Refusing path outside project root: {resolved_candidate}") from exc
    if resolved_candidate == resolved_root:
        raise SafetyError("Refusing to reset the project root")
    return resolved_candidate


def reset_local_paths(config: AppConfig, *, confirmation: str, include_data: bool) -> list[Path]:
    if confirmation != "DELETE GENERATED DATA":
        raise SafetyError('Reset requires --confirm "DELETE GENERATED DATA"')
    targets = [config.project.results_dir]
    if include_data:
        targets.append(config.project.data_dir)
    removed: list[Path] = []
    for target in targets:
        safe_target = contained_path(config.project.root, target)
        if safe_target.exists():
            shutil.rmtree(safe_target)
            removed.append(safe_target)
    return removed
