import asyncio

import pytest

from queuepilot.benchmark import PROFILE_BY_NAME, routing, run_manifest, simulation_run
from queuepilot.measurement import bootstrap_interval, summarize
from queuepilot.simulation import (
    Arrival,
    Record,
    Workload,
    make_trace,
    simulate,
    trace_hash,
)


@pytest.mark.parametrize("workload", list(Workload))
def test_seed_reproduces_trace_and_scheduler_events(workload: Workload) -> None:
    trace = make_trace(29, 38, 80, workload)
    assert trace_hash(trace) == trace_hash(make_trace(29, 38, 80, workload))
    assert trace_hash(trace) != trace_hash(make_trace(47, 38, 80, workload))
    config = routing(PROFILE_BY_NAME["slack-fair"], trace, 0.5)
    records = asyncio.run(
        simulate(trace, config, drain=0.5, worker_loss=workload == Workload.WORKER_LOSS)
    )
    again = asyncio.run(
        simulate(trace, config, drain=0.5, worker_loss=workload == Workload.WORKER_LOSS)
    )
    assert records == again
    assert all(row.terminal >= row.arrival.time for row in records)
    assert {record.arrival.id for record in records} == set(range(len(trace)))
    assert len(records) == len(trace)


def test_summary_keeps_rejections_in_denominator_and_uses_content_timings() -> None:
    one = Arrival(1, 0.0, "a", "sample", 3, 3, 1.0, 0.5, False)
    two = Arrival(2, 0.1, "b", "sample", 3, 4, 0.5, 0.2, False)
    rejected = Arrival(3, 0.2, "a", "sample", 3, 1, 1.0, 0.5, False)
    rows = [
        Record(
            one,
            "completed",
            0.7,
            dispatch=0.2,
            first_content=0.3,
            last_content=0.7,
            output=3,
        ),
        Record(
            two,
            "completed",
            0.9,
            dispatch=0.5,
            first_content=0.6,
            last_content=0.9,
            output=4,
        ),
        Record(rejected, "rejected", 0.2, "queue_full"),
    ]
    result = summarize(rows, 0, 2, simulation=True)
    assert result["offered"] == 3 and result["completed"] == 2
    assert result["slo_attainment"] == pytest.approx(1 / 3)
    assert result["goodput_requests_per_second"] == pytest.approx(0.5)
    assert result["ttft_seconds"]["p50"] == pytest.approx(0.4)
    assert result["tpot_seconds"]["p50"] == pytest.approx(0.15)
    assert result["queue_wait_seconds"]["p50"] == pytest.approx(0.3)
    assert bootstrap_interval([2.0] * 5) == (2.0, 2.0)


def test_bounded_drain_returns_one_event_per_offer_instead_of_waiting_forever() -> None:
    trace = make_trace(11, 30, 1000, Workload.BURSTY)
    profile = PROFILE_BY_NAME["capped-unbounded"]
    manifest = run_manifest(trace, 11, 1000, Workload.BURSTY, 0, 0.002, {})
    rows, completed_manifest, summary = asyncio.run(
        simulation_run(profile, trace, manifest)
    )
    assert completed_manifest["routing"]["queue_capacity"] == len(trace)
    assert any(row.status == "incomplete" for row in rows)
    assert len(rows) == sum(summary["outcomes"].values()) == summary["offered"] == 30
