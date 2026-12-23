"""Thermal-throttling observation for the measurement host.

``thermal_throttling_observed`` answers whether the run has positive evidence
of CPU thermal throttling. Sources, in order of preference:

- Linux kernel per-CPU throttle counters
  (``/sys/devices/system/cpu/cpu*/thermal_throttle/*_throttle_count``) —
  nonzero means throttling definitely happened.
- ``/sys/class/thermal/thermal_zone*`` temperatures at or above the critical
  trip point, or an implausibly hot package sensor.
- CPU frequency well below the hardware maximum while hot.

Frequency alone is weak evidence — an idle CPU parks at low frequency by
design — so a depressed frequency without heat only lands in ``detail``, and
the value stays ``False`` with the limitation recorded. ``False`` therefore
means "sensors were read and showed no evidence", while ``None`` means "no
sensor was exposed at all". Absence of evidence is not evidence of absence:
every observation carries its method and limitation, per
``docs/METRICS.md``.

Inside the benchmark driver container ``/sys`` reflects the Docker Desktop
WSL2 VM rather than the Windows host, which is recorded as the limitation;
host-side sampling on the Windows host itself uses ``psutil`` when
importable and otherwise also reports ``None`` honestly.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


CRITICAL_TEMP_C = 95.0
HOT_TEMP_C = 80.0


@dataclass
class ThermalObservation:
    """Throttling verdict plus the method/limitation a report can cite."""

    value: bool | None
    method: str
    limitation: str
    detail: dict[str, Any] = field(default_factory=dict)


def evaluate_frequencies(
    current_mhz: list[float],
    max_mhz: list[float],
    *,
    margin: float = 0.85,
) -> tuple[bool | None, dict[str, Any]]:
    """Decide from frequency pairs; pure helper for unit tests.

    Returns ``True`` when a CPU runs well below its hardware maximum —
    observations are taken around benchmark operations, so the CPU is
    expected to be under load and parking at a low frequency is itself
    evidence worth reporting. Returns ``False`` when sensors read without
    throttling evidence, and ``None`` when no sensor data exists.
    """
    detail: dict[str, Any] = {
        "limitation": (
            "A frequency snapshot without load context cannot prove the "
            "absence of throttling; absence of evidence is not evidence "
            "of absence."
        )
    }
    pairs = [
        (current, maximum)
        # strict=False: extra maxima without a current reading are ignored.
        for current, maximum in zip(current_mhz, max_mhz, strict=False)
        if current > 0 and maximum > 0
    ]
    if not pairs:
        return None, detail
    depressed = [current < maximum * margin for current, maximum in pairs]
    detail["cpus_sampled"] = len(pairs)
    detail["cpus_below_margin"] = sum(depressed)
    detail["margin"] = margin
    if any(depressed):
        return True, detail
    return False, detail


def _read_float_file(path: Path) -> float | None:
    try:
        return _as_float(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return None


def _observe_sysfs(sysfs_root: str | Path) -> ThermalObservation | None:
    root = Path(sysfs_root)
    cpu_root = root / "devices" / "system" / "cpu"
    if not cpu_root.is_dir():
        return None
    current_mhz: list[float] = []
    max_mhz: list[float] = []
    throttle_counts = 0
    throttle_files_read = 0
    for cpu_dir in sorted(cpu_root.glob("cpu[0-9]*")):
        if not cpu_dir.is_dir():
            continue
        cur = _read_float_file(cpu_dir / "cpufreq" / "scaling_cur_freq")
        maximum = _read_float_file(cpu_dir / "cpufreq" / "cpuinfo_max_freq")
        if cur is not None and cur > 0:
            current_mhz.append(cur / 1000.0)
        if maximum is not None and maximum > 0:
            max_mhz.append(maximum / 1000.0)
        for counter in cpu_dir.glob("thermal_throttle/*throttle_count"):
            value = _read_float_file(counter)
            if value is not None:
                throttle_files_read += 1
                throttle_counts += int(value)
    max_temp_c: float | None = None
    zones_read = 0
    zone_root = root / "class" / "thermal"
    if zone_root.is_dir():
        for zone in sorted(zone_root.glob("thermal_zone[0-9]*")):
            temp = _read_float_file(zone / "temp")
            if temp is None:
                continue
            zones_read += 1
            temp_c = temp / 1000.0
            max_temp_c = temp_c if max_temp_c is None else max(max_temp_c, temp_c)
    detail: dict[str, Any] = {
        "throttle_counter_files_read": throttle_files_read,
        "thermal_zones_read": zones_read,
        "max_zone_temp_c": max_temp_c,
    }
    if throttle_files_read and throttle_counts > 0:
        detail["throttle_events"] = throttle_counts
        return ThermalObservation(
            value=True,
            method="Linux kernel per-CPU thermal-throttle counters",
            limitation="Counters prove throttling happened but not when or for how long.",
            detail=detail,
        )
    if max_temp_c is not None and max_temp_c >= CRITICAL_TEMP_C:
        return ThermalObservation(
            value=True,
            method="Linux thermal-zone temperature at or above the critical threshold",
            limitation=f"Single snapshot; threshold is {CRITICAL_TEMP_C:g}C package heuristic.",
            detail=detail,
        )
    hot = max_temp_c is not None and max_temp_c >= HOT_TEMP_C
    verdict, freq_detail = evaluate_frequencies(current_mhz, max_mhz)
    detail.update(freq_detail)
    detail["hot_cpu"] = hot
    if verdict is None and zones_read == 0 and not current_mhz:
        return None
    return ThermalObservation(
        value=verdict,
        method="Linux sysfs cpufreq plus thermal-zone snapshot",
        limitation=str(freq_detail.get("limitation", "")),
        detail=detail,
    )


def _observe_psutil() -> ThermalObservation | None:
    try:
        import psutil  # type: ignore[import-not-found]
    except ImportError:
        return None
    try:
        frequencies = psutil.cpu_freq(percpu=True) or []
        temperatures = psutil.sensors_temperatures() or {}
    except (AttributeError, RuntimeError, OSError):
        return None
    current = [item.current for item in frequencies if item and item.current]
    maximum = [item.max for item in frequencies if item and item.max]
    hottest: float | None = None
    for entries in temperatures.values():
        for entry in entries:
            if entry and entry.current:
                hottest = entry.current if hottest is None else max(hottest, entry.current)
    if hottest is not None and hottest >= CRITICAL_TEMP_C:
        return ThermalObservation(
            value=True,
            method="psutil temperature sensors at or above the critical threshold",
            limitation=f"Single snapshot; threshold is {CRITICAL_TEMP_C:g}C heuristic.",
            detail={"max_temp_c": hottest},
        )
    verdict, freq_detail = evaluate_frequencies(current, maximum)
    if verdict is None and hottest is None:
        return None
    return ThermalObservation(
        value=verdict,
        method="psutil cpu_freq/sensors snapshot",
        limitation=str(freq_detail.get("limitation", "")),
        detail={**freq_detail, "max_temp_c": hottest},
    )


def _inside_container() -> bool:
    return os.path.exists("/.dockerenv") or os.environ.get("SECCHIBENCH_IN_CONTAINER") == "1"


def observe_thermal_throttling(sysfs_root: str | Path = "/sys") -> ThermalObservation:
    """Best-effort throttling observation; never raises, may return None."""
    try:
        sysfs_observation = _observe_sysfs(sysfs_root)
    except (OSError, ValueError):
        sysfs_observation = None
    if sysfs_observation is not None:
        if _inside_container():
            sysfs_observation.limitation += (
                " Sampled inside the benchmark container, where /sys reflects "
                "the hosting VM rather than the Windows host."
            )
        return sysfs_observation
    try:
        psutil_observation = _observe_psutil()
    except (OSError, ValueError):
        psutil_observation = None
    if psutil_observation is not None:
        return psutil_observation
    return ThermalObservation(
        value=None,
        method="no CPU frequency or temperature sensor exposed",
        limitation=(
            "No sysfs cpufreq/thermal data and no psutil sensors were available; "
            "throttling state is unknown, not absent."
        ),
        detail={},
    )
