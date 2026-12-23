"""Per-operation container resource sampling from cAdvisor or Prometheus.

``docker-compose.yml`` runs Prometheus always and cAdvisor behind the
``container-metrics`` profile. Nothing else in ``src/`` reads either, so this
module fetches container statistics around — never inside — the timed region
and reduces them to the average/peak fields on the operation record. Sources
are never merged into one number (``docs/METRICS.md`` rejects a
combined resource score): CPU, memory, disk, and network stay separate, and
the collection source is recorded in ``instrumentation``.

A missing or unreachable source yields ``None`` for every field and records
the failure; sampling never raises.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

DEFAULT_CADVISOR_URL = "http://cadvisor:8080"
DEFAULT_INTERVAL_S = 0.5


@dataclass
class Sample:
    """One merged observation across the sampled containers."""

    timestamp_s: float
    cpu_pct: float | None = None
    cpu_total_ns: int | None = None
    memory_bytes: int | None = None
    disk_read_bytes: int | None = None
    disk_write_bytes: int | None = None
    network_receive_bytes: int | None = None
    network_transmit_bytes: int | None = None


@dataclass
class ResourceSummary:
    """Average/peak reduction; every field stays None when unobserved."""

    avg_cpu_percent: float | None = None
    peak_cpu_percent: float | None = None
    avg_memory_bytes: int | None = None
    peak_memory_bytes: int | None = None
    disk_read_bytes: int | None = None
    disk_write_bytes: int | None = None
    network_receive_bytes: int | None = None
    network_transmit_bytes: int | None = None
    oom_events: int | None = None
    instrumentation: dict[str, Any] = field(default_factory=dict)


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        try:
            return int(float(value.strip()))
        except ValueError:
            return None
    return None


def _nested(mapping: Any, *keys: str) -> Any:
    current = mapping
    for key in keys:
        if not isinstance(current, Mapping):
            return None
        current = current.get(key)
    return current


def _parse_timestamp(value: Any, fallback: float) -> float:
    if isinstance(value, str):
        text = value.strip()
        # cAdvisor emits nanosecond fractions; fromisoformat needs microseconds.
        match = re.match(r"^(.*[T ])(\d{2}:\d{2}:\d{2})\.(\d+)(.*)$", text)
        if match:
            text = f"{match.group(1)}{match.group(2)}.{match.group(3)[:6]}{match.group(4)}"
        try:
            return dt.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return fallback
    return fallback


def _stat_cpu_total(stat: Mapping[str, Any]) -> int | None:
    return _as_int(_nested(stat, "cpu", "usage", "total"))


def _stat_memory(stat: Mapping[str, Any]) -> int | None:
    memory = stat.get("memory")
    if not isinstance(memory, Mapping):
        return None
    for key in ("working_set", "usage"):
        value = _as_int(memory.get(key))
        if value is not None:
            return value
    return None


def _stat_network(stat: Mapping[str, Any]) -> tuple[int | None, int | None]:
    network = stat.get("network")
    if not isinstance(network, Mapping):
        return None, None
    # Prefer container-level totals: summing every host interface would
    # double-count bridge/veth pairs on the machine root container.
    top_receive = _as_int(network.get("rx_bytes"))
    top_transmit = _as_int(network.get("tx_bytes"))
    interfaces = network.get("interfaces")
    if isinstance(interfaces, list) and interfaces and top_receive is None and top_transmit is None:
        rx_total = 0
        tx_total = 0
        seen_rx = False
        seen_tx = False
        for interface in interfaces:
            if not isinstance(interface, Mapping):
                continue
            rx = _as_int(interface.get("rx_bytes"))
            tx = _as_int(interface.get("tx_bytes"))
            if rx is not None:
                rx_total += rx
                seen_rx = True
            if tx is not None:
                tx_total += tx
                seen_tx = True
        return (rx_total if seen_rx else None, tx_total if seen_tx else None)
    if top_receive is None and top_transmit is None:
        return None, None
    return top_receive, top_transmit


def _stat_blkio(stat: Mapping[str, Any]) -> tuple[int | None, int | None]:
    # Machine-level stats use "diskio", per-container stats use "blkio".
    diskio = stat.get("diskio")
    if isinstance(diskio, Mapping):
        entries = diskio.get("io_service_bytes")
        if isinstance(entries, list) and entries:
            read_total = 0
            write_total = 0
            seen_read = False
            seen_write = False
            for entry in entries:
                if not isinstance(entry, Mapping):
                    continue
                counters = entry.get("stats")
                if not isinstance(counters, Mapping):
                    continue
                read = _as_int(counters.get("Read"))
                write = _as_int(counters.get("Write"))
                if read is not None:
                    read_total += read
                    seen_read = True
                if write is not None:
                    write_total += write
                    seen_write = True
            if seen_read or seen_write:
                return (read_total if seen_read else None, write_total if seen_write else None)
    blkio = stat.get("blkio")
    if not isinstance(blkio, Mapping):
        return None, None
    entries = blkio.get("io_service_bytes_recursive")
    if isinstance(entries, list) and entries:
        read_total = 0
        write_total = 0
        seen_read = False
        seen_write = False
        for entry in entries:
            if not isinstance(entry, Mapping):
                continue
            operation = str(entry.get("op", "")).lower()
            value = _as_int(entry.get("value"))
            if value is None:
                continue
            if operation == "read":
                read_total += value
                seen_read = True
            elif operation == "write":
                write_total += value
                seen_write = True
        return (read_total if seen_read else None, write_total if seen_write else None)
    return _as_int(blkio.get("read_bytes")), _as_int(blkio.get("write_bytes"))


def _as_container_map(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    """Accept both cAdvisor shapes: a name→info map (``/api/v1.3/docker``) and
    a single ContainerInfo (``/api/v1.3/containers/`` root aggregate)."""
    if isinstance(payload.get("stats"), list):
        return {"": payload}
    return payload


def _derive_cpu_pcts(samples: Sequence[Sample]) -> list[float]:
    pcts: list[float] = []
    ordered = sorted(samples, key=lambda item: item.timestamp_s)
    # strict=False: the lagged pairing intentionally drops the newest sample.
    for previous, current in zip(ordered, ordered[1:], strict=False):
        if current.cpu_pct is not None:
            pcts.append(current.cpu_pct)
            continue
        if previous.cpu_total_ns is None or current.cpu_total_ns is None:
            continue
        elapsed = current.timestamp_s - previous.timestamp_s
        if elapsed <= 0:
            continue
        delta_ns = current.cpu_total_ns - previous.cpu_total_ns
        if delta_ns < 0:
            continue
        pcts.append(delta_ns / (elapsed * 1_000_000_000) * 100.0)
    if len(ordered) == 1 and ordered[0].cpu_pct is not None:
        pcts.append(ordered[0].cpu_pct)
    return pcts


def _counter_delta(samples: Sequence[Sample], name: str) -> tuple[int | None, bool]:
    ordered = [item for item in sorted(samples, key=lambda item: item.timestamp_s)]
    values = [getattr(item, name) for item in ordered]
    present = [value for value in values if value is not None]
    if len(present) < 2:
        return None, False
    first = present[0]
    last = present[-1]
    if last < first:
        return None, True
    return last - first, False


def summarize_samples(
    samples: Sequence[Sample],
    *,
    source: str = "unknown",
    errors: Sequence[str] = (),
    vitality: CounterVitality | None = None,
    num_cpus: int | None = None,
) -> ResourceSummary:
    """Reduce merged samples to average/peak fields; never raises.

    ``vitality`` tracks, across a driver session, which cumulative counters
    demonstrably move. A counter that is present but reads an all-zero series
    for the whole session is unmeasured on this platform (Docker Desktop /
    WSL2 does not report per-container blkio), so it yields ``None`` with a
    limitation — never ``0``. Without a vitality object the function stays
    pure and keeps measured zeros.
    """
    summary = ResourceSummary()
    limitations = [
        "CPU percent is aggregate across sampled containers and may exceed 100 "
        "on multi-core hosts; it is not normalized per core.",
        "Disk and network deltas are host/VM-wide aggregates from the "
        "cAdvisor machine root, not the operation's own I/O: identical "
        "operations vary 100x+ run to run (observed 550x on disk reads). "
        "Use only as saturation context, never as per-operation I/O figures.",
        "cAdvisor memory.failcnt is an allocation-stall counter, not an OOM-kill "
        "count, so oom_events has no reliable source in this stack and stays null.",
    ]
    ordered = sorted(samples, key=lambda item: item.timestamp_s)
    pcts = _derive_cpu_pcts(ordered)
    if pcts:
        summary.avg_cpu_percent = sum(pcts) / len(pcts)
        summary.peak_cpu_percent = max(pcts)
    memories = [item.memory_bytes for item in ordered if item.memory_bytes is not None]
    if memories:
        summary.avg_memory_bytes = int(round(sum(memories) / len(memories)))
        summary.peak_memory_bytes = max(memories)
    resets: list[str] = []
    unmeasured: list[str] = []
    for field_name, label in (
        ("disk_read_bytes", "disk read"),
        ("disk_write_bytes", "disk write"),
        ("network_receive_bytes", "network receive"),
        ("network_transmit_bytes", "network transmit"),
    ):
        delta, reset = _counter_delta(ordered, field_name)
        if reset:
            resets.append(label)
            setattr(summary, field_name, None)
        elif delta is None:
            setattr(summary, field_name, None)
        elif delta != 0:
            if vitality is not None:
                vitality.moved.add(field_name)
            setattr(summary, field_name, delta)
        elif vitality is None or field_name in vitality.moved:
            setattr(summary, field_name, delta)
        else:
            setattr(summary, field_name, None)
            unmeasured.append(label)
    if resets:
        limitations.append(
            "Cumulative " + ", ".join(resets) + " counter(s) decreased between "
            "samples (container restart); the affected delta stays null."
        )
    if unmeasured:
        limitations.append(
            "Cumulative " + ", ".join(unmeasured) + " counter(s) never moved "
            "during this session; treated as unmeasured on this platform "
            "(Docker Desktop/WSL2), not zero."
        )
    summary.instrumentation = {
        "method": "Background cAdvisor sampling around the timed region",
        "source": source,
        "scope": "machine-root aggregate (all containers on the Docker host/VM)",
        "sample_count": len(ordered),
        "cpu_method": "cAdvisor cpu.usage.total deltas / wall-clock interval x 100",
        "cpu_unit": (
            "percent of a single core, summed as a host-aggregate across "
            "sampled containers; values above 100 are normal on multi-core "
            "hosts, and peaks above the machine core count indicate "
            "platform counter jitter — treat peaks cautiously, averages "
            "are the robust figure."
        ),
        "memory_method": "cAdvisor memory working_set (fallback: usage)",
        "io_method": "diskio io_service_bytes / blkio counters and network byte deltas",
        "limitations": limitations,
    }
    if num_cpus is not None:
        summary.instrumentation["driver_visible_cpus"] = num_cpus
    if errors:
        summary.instrumentation["resource_error"] = "; ".join(errors)
    if not ordered:
        summary.instrumentation["limitation"] = (
            "No resource samples were collected; every resource field stays null."
        )
    return summary


class CounterVitality:
    """Session-scoped record of which cumulative counters demonstrably move.

    One instance lives for a whole driver process (see ``session_vitality``);
    every summary marks the counters whose delta was nonzero. Counters that
    never move are unmeasured on this platform, not zero.
    """

    def __init__(self) -> None:
        self.moved: set[str] = set()


_SESSION_VITALITY = CounterVitality()


def session_vitality() -> CounterVitality:
    """Return the process-wide counter-vitality tracker."""
    return _SESSION_VITALITY


def reset_session_vitality() -> None:
    """Clear the process-wide tracker (unit tests only)."""
    _SESSION_VITALITY.moved.clear()


def _merge_indexed(
    per_container: list[list[dict[str, Any]]],
) -> list[Sample]:
    """Merge per-container interval observations by scrape index.

    cAdvisor scrapes every container on the same housekeeping cadence, so
    entries at the same index describe the same interval. CPU totals and
    memory/counters are summed across containers per index.
    """
    samples: list[Sample] = []
    if not per_container:
        return samples
    width = max(len(series) for series in per_container)

    def _add(current: int | None, value: int | None) -> int | None:
        if value is None:
            return current
        return (current or 0) + value

    for index in range(width):
        timestamp: float | None = None
        cpu_total: int | None = None
        memory: int | None = None
        disk_read: int | None = None
        disk_write: int | None = None
        net_rx: int | None = None
        net_tx: int | None = None
        seen_any = False
        for series in per_container:
            if index >= len(series):
                continue
            entry = series[index]
            seen_any = True
            if timestamp is None:
                timestamp = entry["timestamp_s"]
            cpu_total = _add(cpu_total, entry["cpu_total_ns"])
            memory = _add(memory, entry["memory_bytes"])
            disk_read = _add(disk_read, entry["disk_read_bytes"])
            disk_write = _add(disk_write, entry["disk_write_bytes"])
            net_rx = _add(net_rx, entry["net_rx"])
            net_tx = _add(net_tx, entry["net_tx"])
        if not seen_any:
            continue
        samples.append(
            Sample(
                timestamp_s=timestamp if timestamp is not None else float(index),
                cpu_total_ns=cpu_total,
                memory_bytes=memory,
                disk_read_bytes=disk_read,
                disk_write_bytes=disk_write,
                network_receive_bytes=net_rx,
                network_transmit_bytes=net_tx,
            )
        )
    return samples


def cadvisor_payload_to_samples(payload: Mapping[str, Any]) -> list[Sample]:
    """Convert a recorded cAdvisor payload to samples.

    Accepts the ``/api/v1.3/docker`` name→info map and the
    ``/api/v1.3/containers/`` single-ContainerInfo root aggregate.
    """
    if not isinstance(payload, Mapping):
        return []
    per_container: list[list[dict[str, Any]]] = []
    for info in _as_container_map(payload).values():
        if not isinstance(info, Mapping):
            continue
        stats = info.get("stats")
        if not isinstance(stats, list) or not stats:
            continue
        series: list[dict[str, Any]] = []
        for position, stat in enumerate(stats):
            if not isinstance(stat, Mapping):
                continue
            receive, transmit = _stat_network(stat)
            disk_read, disk_write = _stat_blkio(stat)
            series.append(
                {
                    "timestamp_s": _parse_timestamp(stat.get("timestamp"), float(position)),
                    "cpu_total_ns": _stat_cpu_total(stat),
                    "memory_bytes": _stat_memory(stat),
                    "disk_read_bytes": disk_read,
                    "disk_write_bytes": disk_write,
                    "net_rx": receive,
                    "net_tx": transmit,
                }
            )
        if series:
            per_container.append(series)
    return _merge_indexed(per_container)


def cadvisor_snapshot_to_sample(payload: Mapping[str, Any], timestamp_s: float) -> Sample | None:
    """Reduce one live cAdvisor fetch (latest stat per container) to a Sample."""
    if not isinstance(payload, Mapping):
        return None
    merged = Sample(timestamp_s=timestamp_s)
    seen = False
    for info in _as_container_map(payload).values():
        if not isinstance(info, Mapping):
            continue
        stats = info.get("stats")
        if not isinstance(stats, list) or not stats:
            continue
        stat = stats[-1]
        if not isinstance(stat, Mapping):
            continue
        seen = True
        cpu = _stat_cpu_total(stat)
        if cpu is not None:
            merged.cpu_total_ns = (merged.cpu_total_ns or 0) + cpu
        memory = _stat_memory(stat)
        if memory is not None:
            merged.memory_bytes = (merged.memory_bytes or 0) + memory
        receive, transmit = _stat_network(stat)
        if receive is not None:
            merged.network_receive_bytes = (merged.network_receive_bytes or 0) + receive
        if transmit is not None:
            merged.network_transmit_bytes = (merged.network_transmit_bytes or 0) + transmit
        disk_read, disk_write = _stat_blkio(stat)
        if disk_read is not None:
            merged.disk_read_bytes = (merged.disk_read_bytes or 0) + disk_read
        if disk_write is not None:
            merged.disk_write_bytes = (merged.disk_write_bytes or 0) + disk_write
    return merged if seen else None


def prometheus_matrix_to_samples(
    payload: Mapping[str, Any], *, num_cpus: int | None = None
) -> list[Sample]:
    """Convert a Prometheus ``query_range`` matrix payload to samples.

    CPU seconds-total series are summed across matches per timestamp and
    reduced to aggregate percent via consecutive deltas; memory series are
    summed. ``num_cpus`` is recorded for interpretation only — the percent
    stays aggregate so it is comparable with the cAdvisor path.
    """
    if not isinstance(payload, Mapping):
        return []
    data = payload.get("data")
    results = data.get("result") if isinstance(data, Mapping) else None
    if not isinstance(results, list):
        return []
    cpu_series: list[dict[float, float]] = []
    memory_series: list[dict[float, float]] = []
    for result in results:
        if not isinstance(result, Mapping):
            continue
        metric = result.get("metric")
        name = metric.get("__name__", "") if isinstance(metric, Mapping) else ""
        points: dict[float, float] = {}
        values = result.get("values")
        if isinstance(values, list):
            for point in values:
                if not isinstance(point, list) or len(point) != 2:
                    continue
                try:
                    stamp = float(point[0])
                    val = float(point[1])
                except (TypeError, ValueError):
                    continue
                points[stamp] = val
        if not points:
            continue
        if "cpu_usage_seconds_total" in name or name == "cpu_usage_seconds":
            cpu_series.append(points)
        elif "memory_working_set_bytes" in name or "memory_usage_bytes" in name:
            memory_series.append(points)
    stamps = sorted({stamp for series in cpu_series + memory_series for stamp in series})
    samples: list[Sample] = []
    for stamp in stamps:
        cpu_total = sum(series[stamp] for series in cpu_series if stamp in series)
        has_cpu = any(stamp in series for series in cpu_series)
        memory = sum(series[stamp] for series in memory_series if stamp in series)
        has_memory = any(stamp in series for series in memory_series)
        samples.append(
            Sample(
                timestamp_s=stamp,
                cpu_total_ns=int(cpu_total * 1_000_000_000) if has_cpu else None,
                memory_bytes=int(memory) if has_memory else None,
            )
        )
    return samples


def fetch_json(url: str, timeout_s: float = 5.0) -> tuple[Any | None, str | None]:
    """GET a JSON endpoint; return ``(payload, None)`` or ``(None, error)``."""
    try:
        with urllib.request.urlopen(url, timeout=timeout_s) as response:
            return json.load(response), None
    except (urllib.error.URLError, OSError, ValueError, TimeoutError) as exc:
        return None, f"{type(exc).__name__}: {exc}"


Fetcher = Callable[[], tuple[list[Sample] | Sample | None, str]]


def cadvisor_fetcher(
    base_url: str | None = None, timeout_s: float = 5.0
) -> Fetcher:
    """Build the default fetcher polling cAdvisor's machine-root endpoint.

    ``/api/v1.3/containers/`` aggregates the whole host/VM, which works even
    where the ``/docker`` subtree is empty (Docker Desktop exposes no
    per-container metadata to cAdvisor, so driver/worker-scoped sampling is
    unavailable there). Disk and network deltas from this endpoint are
    therefore host-aggregate-only and must never be read as per-operation
    I/O; the aggregate is symmetric across formats and its scope is recorded
    in ``instrumentation``.
    """

    def fetch() -> tuple[list[Sample] | Sample | None, str]:
        root = base_url or os.environ.get("SECCHIBENCH_CADVISOR_URL", DEFAULT_CADVISOR_URL)
        endpoint = f"{root.rstrip('/')}/api/v1.3/containers/"
        payload, error = fetch_json(endpoint, timeout_s)
        source = f"cadvisor:{endpoint}"
        if error is not None or not isinstance(payload, Mapping):
            return None, source
        return cadvisor_snapshot_to_sample(payload, time.time()), source

    return fetch


class ResourceSampler:
    """Background sampler used around — never inside — the timed region.

    Enters, polls the fetcher every ``interval_s`` seconds on a daemon thread,
    and on exit :meth:`summary` reduces the snapshots. Every failure mode
    yields all-``None`` fields plus an instrumentation note; never raises.
    """

    def __init__(
        self,
        *,
        fetcher: Fetcher | None = None,
        interval_s: float = DEFAULT_INTERVAL_S,
    ) -> None:
        self._fetcher = fetcher or cadvisor_fetcher()
        self._interval_s = max(0.05, interval_s)
        self._snapshots: list[Sample] = []
        self._errors: list[str] = []
        self._source = "unknown"
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._poll, name="secchibench-resources", daemon=True
        )

    def _poll(self) -> None:
        while not self._stop.is_set():
            try:
                snapshot, source = self._fetcher()
                self._source = source
                if isinstance(snapshot, Sample):
                    self._snapshots.append(snapshot)
                elif isinstance(snapshot, list):
                    self._snapshots.extend(item for item in snapshot if isinstance(item, Sample))
                else:
                    self._errors.append("metrics endpoint returned no parseable sample")
            except Exception as exc:  # noqa: BLE001 — sampling must never fail the run
                self._errors.append(f"{type(exc).__name__}: {exc}")
            self._stop.wait(self._interval_s)

    def __enter__(self) -> ResourceSampler:
        try:
            snapshot, source = self._fetcher()
            self._source = source
            if isinstance(snapshot, Sample):
                self._snapshots.append(snapshot)
        except Exception as exc:  # noqa: BLE001
            self._errors.append(f"{type(exc).__name__}: {exc}")
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._stop.set()
        self._thread.join(timeout=5.0)
        try:
            snapshot, _source = self._fetcher()
            if isinstance(snapshot, Sample):
                self._snapshots.append(snapshot)
        except Exception as exc:  # noqa: BLE001
            self._errors.append(f"{type(exc).__name__}: {exc}")

    def summary(self) -> ResourceSummary:
        try:
            return summarize_samples(
                list(self._snapshots),
                source=self._source,
                errors=list(self._errors),
                vitality=session_vitality(),
                num_cpus=os.cpu_count(),
            )
        except Exception as exc:  # noqa: BLE001
            summary = ResourceSummary()
            summary.instrumentation = {
                "method": "Background cAdvisor/Prometheus sampling around the timed region",
                "source": self._source,
                "resource_error": f"{type(exc).__name__}: {exc}",
            }
            return summary
