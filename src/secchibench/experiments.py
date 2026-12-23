"""Experiment registry and deterministic execution schedules."""

from __future__ import annotations

import dataclasses
import random
from collections.abc import Iterable, Sequence

EXPERIMENTS = (
    "baseline",
    "bulk-load",
    "mutations",
    "incremental-refresh",
    "merge-size",
    "metadata-planning",
    "selectivity",
    "projection",
    "query-mode",
    "concurrency",
)

# Families that never modify a table. Their repetitions can run in separate
# drivers with a rotated format order.
READ_ONLY_EXPERIMENTS: frozenset[str] = frozenset({"selectivity", "projection", "query-mode"})

# Concurrency reloads its table before every level, so its repetitions are
# independent of each other and can be rotated in the same way.
ROTATED_EXPERIMENTS: frozenset[str] = READ_ONLY_EXPERIMENTS | {"concurrency"}

# A cold observation is deliberately limited to queries whose one-action
# driver cost is justified by the cache comparison.  Every requested
# repetition still gets a post-reset observation for each selected query.
COLD_QUERY_SUBSET: tuple[int, ...] = (1, 6, 18)


@dataclasses.dataclass(frozen=True)
class RunSpec:
    experiment: str
    table_format: str
    query_number: int | None
    repetition: int
    warmup: bool
    cache_state: str
    parameters: dict[str, object]


def rotated_order(items: Sequence[str], repetition: int, seed: int) -> list[str]:
    if not items:
        return []
    shuffled = list(items)
    random.Random(seed).shuffle(shuffled)
    shift = repetition % len(shuffled)
    return shuffled[shift:] + shuffled[:shift]


def query_schedule(
    *,
    experiment: str,
    formats: Sequence[str],
    queries: Sequence[int],
    repetitions: int,
    warmups: int,
    cache_states: Sequence[str],
    seed: int,
    parameters: dict[str, object] | None = None,
    repetition_start: int = 1,
) -> list[RunSpec]:
    """Build warm-up and measured passes.

    ``repetition_start`` above one is used when each repetition runs in its own
    driver. Pass numbers then continue across drivers, so warm-up records stay
    unique within a run and the query order still changes between repetitions.
    """
    if repetitions <= 0 or warmups < 0 or repetition_start <= 0:
        raise ValueError("repetitions must be positive and warmups non-negative")
    schedule: list[RunSpec] = []
    total = warmups + repetitions
    first_warmup = (repetition_start - 1) * warmups + 1
    first_pass = (repetition_start - 1) * (warmups + 1)
    for pass_index in range(total):
        repetition = first_pass + pass_index
        is_warmup = pass_index < warmups
        measured_repetition = pass_index - warmups + repetition_start
        for cache_state in cache_states:
            for table_format in rotated_order(formats, repetition, seed):
                query_order = list(queries)
                random.Random(seed + repetition * 1009 + len(table_format)).shuffle(query_order)
                for query in query_order:
                    schedule.append(
                        RunSpec(
                            experiment=experiment,
                            table_format=table_format,
                            query_number=query,
                            repetition=(
                                first_warmup + pass_index if is_warmup else measured_repetition
                            ),
                            warmup=is_warmup,
                            cache_state=cache_state,
                            parameters=dict(parameters or {}),
                        )
                    )
    return schedule


def dedicated_cold_schedule(
    *,
    experiment: str,
    formats: Sequence[str],
    queries: Sequence[int],
    repetitions: int,
    seed: int,
    parameters: dict[str, object] | None = None,
) -> list[RunSpec]:
    """Build one cold action for every selected query/repetition/format cell.

    The caller places a host-side cache reset immediately before each returned
    spec's driver invocation.  Keeping one action in each driver means no
    later action can inherit session warming while retaining the ``cold``
    label.  The order rotates formats with the same deterministic schedule
    policy used by the full query matrix.
    """
    if repetitions <= 0:
        raise ValueError("repetitions must be positive")
    requested = set(queries)
    selected_queries = tuple(query for query in COLD_QUERY_SUBSET if query in requested)
    schedule: list[RunSpec] = []
    for repetition in range(1, repetitions + 1):
        for table_format in rotated_order(formats, repetition - 1, seed):
            query_order = list(selected_queries)
            random.Random(seed + (repetition - 1) * 1009 + len(table_format)).shuffle(query_order)
            for query in query_order:
                schedule.append(
                    RunSpec(
                        experiment=experiment,
                        table_format=table_format,
                        query_number=query,
                        repetition=repetition,
                        warmup=False,
                        cache_state="cold",
                        parameters=dict(parameters or {}),
                    )
                )
    return schedule


def missing_repetitions(
    records: Iterable[dict[str, object]], expected: int
) -> dict[tuple[object, ...], list[int]]:
    groups: dict[tuple[object, ...], set[int]] = {}
    for record in records:
        if record.get("warmup") or record.get("status") != "success" or not record.get("valid"):
            continue
        key = (
            record.get("experiment"),
            record.get("format"),
            record.get("query_id"),
            record.get("cache_state"),
            record.get("scale_factor"),
            record.get("compression"),
            record.get("partitioning"),
            record.get("target_file_size_mb"),
            record.get("achieved_file_count"),
            record.get("table_mode"),
        )
        repetition = record.get("repetition")
        if isinstance(repetition, int):
            groups.setdefault(key, set()).add(repetition)
    required = set(range(1, expected + 1))
    return {
        key: sorted(required - values)
        for key, values in groups.items()
        if required - values
    }


def parse_fraction_list(value: str) -> tuple[float, ...]:
    try:
        fractions = tuple(float(item.strip()) for item in value.split(",") if item.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid fraction list: {value}") from exc
    if not fractions or any(item <= 0 or item > 1 for item in fractions):
        raise ValueError("Fractions must be in the interval (0, 1]")
    return fractions


def parse_reader_count_list(value: str | Sequence[int]) -> tuple[int, ...]:
    """Parse concurrent reader counts; zero means a writer on its own."""
    try:
        items = value.split(",") if isinstance(value, str) else value
        readers = tuple(int(item) for item in items if str(item).strip())
    except ValueError as exc:
        raise ValueError(f"Invalid reader count list: {value}") from exc
    if not readers or any(item < 0 for item in readers) or len(set(readers)) != len(readers):
        raise ValueError("Reader counts must be distinct non-negative integers")
    return readers


def concurrency_levels(readers: Sequence[int]) -> tuple[tuple[int, bool], ...]:
    """Pair every reader count with and without a concurrent writer."""
    return tuple(
        (count, writer) for count in readers for writer in (False, True) if count or writer
    )


def parse_file_count_list(value: str | Sequence[int]) -> tuple[int, ...]:
    if isinstance(value, str):
        try:
            file_counts = tuple(int(item.strip()) for item in value.split(",") if item.strip())
        except ValueError as exc:
            raise ValueError(f"Invalid file count list: {value}") from exc
    else:
        file_counts = tuple(value)
    if not file_counts or any(
        isinstance(item, bool) or not isinstance(item, int) or item <= 0
        for item in file_counts
    ):
        raise ValueError("File counts must be positive integers")
    return file_counts
