"""Dependency-free descriptive statistics and confidence intervals."""

from __future__ import annotations

import dataclasses
import math
import statistics
from collections.abc import Iterable

# Two-sided 95% Student t critical values for df 1..30; normal approximation above 30.
_T95 = (
    0.0,
    12.706,
    4.303,
    3.182,
    2.776,
    2.571,
    2.447,
    2.365,
    2.306,
    2.262,
    2.228,
    2.201,
    2.179,
    2.160,
    2.145,
    2.131,
    2.120,
    2.110,
    2.101,
    2.093,
    2.086,
    2.080,
    2.074,
    2.069,
    2.064,
    2.060,
    2.056,
    2.052,
    2.048,
    2.045,
    2.042,
)


def percentile(values: Iterable[float], probability: float) -> float:
    samples = sorted(float(value) for value in values)
    if not samples:
        raise ValueError("percentile requires at least one value")
    if not 0 <= probability <= 1:
        raise ValueError("probability must be between 0 and 1")
    position = (len(samples) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return samples[lower]
    weight = position - lower
    return samples[lower] * (1 - weight) + samples[upper] * weight


@dataclasses.dataclass(frozen=True)
class Summary:
    count: int
    mean: float
    median: float
    p95: float
    standard_deviation: float
    coefficient_of_variation: float
    ci95_low: float
    ci95_high: float
    ci95_method: str
    minimum: float
    maximum: float
    excessive_variability: bool

    def as_dict(self) -> dict[str, int | float | bool | str]:
        return dataclasses.asdict(self)


def summarize(values: Iterable[float], *, cv_threshold: float = 0.20) -> Summary:
    samples = [float(value) for value in values]
    if not samples:
        raise ValueError("summarize requires at least one value")
    count = len(samples)
    mean = statistics.fmean(samples)
    median = statistics.median(samples)
    standard_deviation = statistics.stdev(samples) if count > 1 else 0.0
    cv = standard_deviation / abs(mean) if mean else (math.inf if standard_deviation else 0.0)
    if count > 1:
        degrees = count - 1
        critical = _T95[degrees] if degrees <= 30 else 1.96
        margin = critical * standard_deviation / math.sqrt(count)
        method = "two-sided 95% Student t interval"
    else:
        margin = 0.0
        method = "not estimable from one observation"
    return Summary(
        count=count,
        mean=mean,
        median=median,
        p95=percentile(samples, 0.95),
        standard_deviation=standard_deviation,
        coefficient_of_variation=cv,
        ci95_low=mean - margin,
        ci95_high=mean + margin,
        ci95_method=method,
        minimum=min(samples),
        maximum=max(samples),
        excessive_variability=cv > cv_threshold,
    )
