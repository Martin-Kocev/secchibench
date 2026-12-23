"""Unit tests for thermal-throttling observation."""

from __future__ import annotations

import unittest

from secchibench.thermal import evaluate_frequencies, observe_thermal_throttling


class ThermalTests(unittest.TestCase):
    def test_depressed_frequencies_report_throttling(self) -> None:
        observed, _detail = evaluate_frequencies(
            [1200.0, 1100.0], [3600.0, 3600.0], margin=0.85
        )
        self.assertTrue(observed)

    def test_healthy_frequencies_report_no_evidence(self) -> None:
        observed, detail = evaluate_frequencies(
            [3500.0, 3400.0], [3600.0, 3600.0], margin=0.85
        )
        self.assertFalse(observed)
        self.assertIn("limitation", detail)

    def test_missing_sensors_yield_none(self) -> None:
        observed, detail = evaluate_frequencies([], [], margin=0.85)
        self.assertIsNone(observed)
        self.assertIn("limitation", detail)

    def test_observe_without_sysfs_yields_none_not_false(self) -> None:
        from unittest import mock

        with mock.patch(
            "secchibench.thermal._observe_psutil", return_value=None
        ):
            observation = observe_thermal_throttling(sysfs_root="/nonexistent-sysfs-for-tests")
        self.assertIsNone(observation.value)
        self.assertTrue(observation.limitation)


if __name__ == "__main__":
    unittest.main()
