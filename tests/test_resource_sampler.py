"""Unit tests for the container resource sampler.

No live Docker/Prometheus stack is required: all tests run against recorded
cAdvisor/Prometheus JSON fixtures or injected failing fetchers.
"""

from __future__ import annotations

import json
import unittest
import urllib.error
from pathlib import Path

from secchibench.resource_sampler import (
    ResourceSampler,
    cadvisor_payload_to_samples,
    prometheus_matrix_to_samples,
    summarize_samples,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures"


def _cadvisor_payload() -> dict:
    path = FIXTURES / "cadvisor" / "docker-stats.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _prometheus_payload() -> dict:
    path = FIXTURES / "prometheus" / "query-range.json"
    return json.loads(path.read_text(encoding="utf-8"))


class CadvisorSamplerTests(unittest.TestCase):
    def test_cadvisor_fixture_produces_expected_avg_and_peak(self) -> None:
        samples = cadvisor_payload_to_samples(_cadvisor_payload())
        # Two containers x two one-second intervals, aggregated per interval.
        summary = summarize_samples(samples)
        self.assertAlmostEqual(float(summary.avg_cpu_percent or 0.0), 200.0)
        self.assertAlmostEqual(float(summary.peak_cpu_percent or 0.0), 250.0)
        # Memory prefers cAdvisor working_set over usage (excludes page cache):
        # worker [480M, 580M, 530M] + minio [190M, 190M, 190M].
        self.assertEqual(summary.avg_memory_bytes, 720000000)
        self.assertEqual(summary.peak_memory_bytes, 770000000)
        self.assertEqual(summary.network_receive_bytes, 2100)
        self.assertEqual(summary.network_transmit_bytes, 600)
        self.assertEqual(summary.disk_read_bytes, 8192)
        self.assertEqual(summary.disk_write_bytes, 1400)

    def test_machine_root_fixture_prefers_totals_over_interfaces(self) -> None:
        path = FIXTURES / "cadvisor" / "machine-root.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        summary = summarize_samples(cadvisor_payload_to_samples(payload))
        self.assertAlmostEqual(float(summary.avg_cpu_percent or 0.0), 300.0)
        self.assertAlmostEqual(float(summary.peak_cpu_percent or 0.0), 400.0)
        self.assertEqual(summary.avg_memory_bytes, 1100000000)
        self.assertEqual(summary.peak_memory_bytes, 1200000000)
        # Top-level rx/tx (50/15), not the summed bridge/veth interfaces (100/30).
        self.assertEqual(summary.network_receive_bytes, 50)
        self.assertEqual(summary.network_transmit_bytes, 15)
        self.assertEqual(summary.disk_read_bytes, 500)
        self.assertEqual(summary.disk_write_bytes, 50)

    def test_prometheus_fixture_produces_expected_avg_and_peak(self) -> None:
        samples = prometheus_matrix_to_samples(_prometheus_payload(), num_cpus=1)
        summary = summarize_samples(samples)
        self.assertAlmostEqual(float(summary.avg_cpu_percent or 0.0), 150.0)
        self.assertAlmostEqual(float(summary.peak_cpu_percent or 0.0), 200.0)
        self.assertEqual(summary.avg_memory_bytes, 550000000)
        self.assertEqual(summary.peak_memory_bytes, 600000000)

    def test_unreachable_endpoint_yields_none_without_raising(self) -> None:
        def failing_fetcher() -> dict:
            raise urllib.error.URLError("connection refused")

        sampler = ResourceSampler(fetcher=failing_fetcher, interval_s=60.0)
        with sampler:
            summary = sampler.summary()
        self.assertIsNone(summary.avg_cpu_percent)
        self.assertIsNone(summary.peak_cpu_percent)
        self.assertIsNone(summary.avg_memory_bytes)
        self.assertIsNone(summary.peak_memory_bytes)
        self.assertIsNone(summary.disk_read_bytes)
        self.assertIsNone(summary.disk_write_bytes)
        self.assertIsNone(summary.network_receive_bytes)
        self.assertIsNone(summary.network_transmit_bytes)
        self.assertIn("resource_error", summary.instrumentation)

    def test_empty_payload_yields_none_without_raising(self) -> None:
        summary = summarize_samples(cadvisor_payload_to_samples({}))
        self.assertIsNone(summary.avg_cpu_percent)
        self.assertIsNone(summary.peak_memory_bytes)
        self.assertIsNone(summary.disk_read_bytes)

    def test_all_zero_counters_yield_none_with_limitation(self) -> None:
        # An all-zero cumulative series is unmeasured on this
        # platform (Docker Desktop/WSL2), never a measured zero.
        from secchibench.resource_sampler import CounterVitality, Sample

        samples = [
            Sample(timestamp_s=1.0, memory_bytes=500, disk_read_bytes=0,
                   disk_write_bytes=0, network_receive_bytes=0,
                   network_transmit_bytes=0),
            Sample(timestamp_s=2.0, memory_bytes=500, disk_read_bytes=0,
                   disk_write_bytes=0, network_receive_bytes=0,
                   network_transmit_bytes=0),
        ]
        summary = summarize_samples(samples, vitality=CounterVitality())
        self.assertIsNone(summary.disk_read_bytes)
        self.assertIsNone(summary.disk_write_bytes)
        self.assertIsNone(summary.network_receive_bytes)
        self.assertIsNone(summary.network_transmit_bytes)
        limitations = " ".join(summary.instrumentation["limitations"])
        self.assertIn("unmeasured", limitations)

    def test_moved_counter_keeps_measured_zero(self) -> None:
        # Once a counter demonstrably moves in-session, later zeros are real.
        from secchibench.resource_sampler import CounterVitality, Sample

        vitality = CounterVitality()
        moving = [
            Sample(timestamp_s=1.0, disk_read_bytes=100),
            Sample(timestamp_s=2.0, disk_read_bytes=600),
        ]
        first = summarize_samples(moving, vitality=vitality)
        self.assertEqual(first.disk_read_bytes, 500)
        still = [
            Sample(timestamp_s=3.0, disk_read_bytes=600),
            Sample(timestamp_s=4.0, disk_read_bytes=600),
        ]
        second = summarize_samples(still, vitality=vitality)
        self.assertEqual(second.disk_read_bytes, 0)


if __name__ == "__main__":
    unittest.main()
