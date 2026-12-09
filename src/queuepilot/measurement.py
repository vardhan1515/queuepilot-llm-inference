import math
import random
from collections import Counter, defaultdict
from statistics import fmean
from typing import Any

from queuepilot.simulation import TENANT_WEIGHTS, Record


def percentile(values: list[float], quantile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * quantile
    low = math.floor(position)
    return ordered[low] + (ordered[math.ceil(position)] - ordered[low]) * (
        position - low
    )


def latency(values: list[float]) -> dict[str, float | None]:
    return {f"p{level}": percentile(values, level / 100) for level in (50, 95, 99)}


def attained(record: Record) -> bool:
    arrival = record.arrival
    started = (
        record.client_started if record.client_started is not None else arrival.time
    )
    return (
        record.status == "completed"
        and record.first_content is not None
        and record.first_content - started <= arrival.ttft
        and record.terminal - started <= arrival.deadline
    )


def shared_queue_fairness(
    records: list[Record], window_start: float, window_end: float
) -> float | None:
    edges: list[tuple[float, str, int]] = []
    tenants = {record.arrival.tenant for record in records}
    if len(tenants) < 2:
        return None
    for record in records:
        stop = record.dispatch
        if stop is None and record.status in {"expired", "incomplete"}:
            stop = record.terminal
        start = max(window_start, record.arrival.time)
        if stop is not None:
            stop = min(window_end, stop)
        if stop is not None and stop > start:
            edges.extend(
                (
                    (start, record.arrival.tenant, 1),
                    (stop, record.arrival.tenant, -1),
                )
            )

    counts: Counter[str] = Counter()
    windows = []
    previous = 0.0
    for time, tenant, delta in sorted(edges):
        if time > previous and all(counts[key] > 0 for key in tenants):
            windows.append((previous, time))
        counts[tenant] += delta
        previous = time
    if not windows:
        return None

    served: Counter[str] = Counter()
    for record in records:
        if (
            record.first_content is None
            or record.last_content is None
            or not record.output
        ):
            continue
        step = (record.last_content - record.first_content) / max(1, record.output - 1)
        for index in range(record.output):
            point = record.first_content + index * step
            if any(start <= point < end for start, end in windows):
                served[record.arrival.tenant] += 1
    normalized = [served[tenant] / TENANT_WEIGHTS[tenant] for tenant in sorted(tenants)]
    squares = sum(value * value for value in normalized)
    if not squares:
        return None
    return sum(normalized) ** 2 / (len(tenants) * squares)


def summarize(
    records: list[Record], start: float, end: float, *, simulation: bool
) -> dict[str, Any]:
    measured = [record for record in records if start <= record.arrival.time < end]
    completed = [record for record in measured if record.status == "completed"]
    first = [
        record.first_content - request_start(record)
        for record in completed
        if record.first_content is not None
    ]
    per_token = [
        (record.last_content - record.first_content) / (record.output - 1)
        for record in completed
        if record.first_content is not None
        and record.last_content is not None
        and record.output > 1
    ]
    wall = end - start
    successes = sum(map(attained, measured))
    outcomes = Counter(record.status for record in measured)
    groups: dict[str, list[Record]] = defaultdict(list)
    for record in measured:
        groups[record.arrival.workload].append(record)
    return {
        "offered": len(measured),
        "completed": len(completed),
        "outcomes": dict(outcomes),
        "window_seconds": wall,
        "slo_successes": successes,
        "slo_attainment": successes / len(measured) if measured else None,
        "rejection_rate": outcomes["rejected"] / len(measured) if measured else None,
        "goodput_requests_per_second": successes / wall if wall > 0 else None,
        "throughput_requests_per_second": len(completed) / wall if wall > 0 else None,
        "output_units_per_second": sum(row.output for row in measured) / wall
        if wall > 0
        else None,
        "ttft_seconds": latency(first),
        "tpot_seconds": latency(per_token),
        "e2e_seconds": latency(
            [record.terminal - request_start(record) for record in completed]
        ),
        "client_offer_lag_seconds": latency(
            [
                record.client_started - record.arrival.time
                for record in measured
                if record.client_started is not None
            ]
        ),
        "queue_wait_seconds": latency(
            [
                record.dispatch - record.arrival.time
                for record in measured
                if record.dispatch is not None
            ]
        ),
        "weighted_service_fairness": shared_queue_fairness(records, start, end)
        if simulation
        else None,
        "classes": {
            tag: {"offered": len(items), "successes": sum(map(attained, items))}
            for tag, items in sorted(groups.items())
        },
    }


def request_start(record: Record) -> float:
    return (
        record.client_started
        if record.client_started is not None
        else record.arrival.time
    )


def recovery_seconds(
    records: list[Record], fault_time: float, observation_end: float
) -> float | None:
    consecutive = 0
    window = 0.25
    start = fault_time
    while start + window <= observation_end:
        items = [row for row in records if start <= row.arrival.time < start + window]
        meets_target = (
            len(items) >= 3 and sum(map(attained, items)) / len(items) >= 0.70
        )
        consecutive = consecutive + 1 if meets_target else 0
        if consecutive == 2:
            return start + window - fault_time
        start += window
    return None


def bootstrap_interval(
    values: list[float], seed: int = 2026, trials: int = 2000
) -> tuple[float, float]:
    rng = random.Random(seed)
    distributions = [fmean(rng.choices(values, k=len(values))) for _ in range(trials)]
    low, high = percentile(distributions, 0.025), percentile(distributions, 0.975)
    assert low is not None and high is not None
    return low, high
