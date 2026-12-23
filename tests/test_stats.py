from __future__ import annotations

import math
import unittest

from secchibench.stats import percentile, summarize


class StatisticsTests(unittest.TestCase):
    def test_percentile_uses_linear_interpolation(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4, 5], 0.95), 4.8)

    def test_summary_reports_student_t_interval(self) -> None:
        result = summarize([10, 11, 12, 13, 14])
        self.assertEqual(result.count, 5)
        self.assertEqual(result.mean, 12)
        self.assertLess(result.ci95_low, result.mean)
        self.assertGreater(result.ci95_high, result.mean)
        self.assertIn("Student t", result.ci95_method)

    def test_zero_mean_cv_is_defined(self) -> None:
        self.assertTrue(math.isinf(summarize([-1, 1]).coefficient_of_variation))

    def test_empty_input_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            summarize([])


if __name__ == "__main__":
    unittest.main()
