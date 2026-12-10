import json
from dataclasses import replace
from pathlib import Path

import pytest
from pydantic import ValidationError

from queuepilot.cpu_benchmark import Plan
from queuepilot.cpu_calibration import CalibrationSample, holdout_errors
from queuepilot.cpu_results import (
    CONDITIONS,
    DEADLINE_POLICIES,
    POLICIES,
    Event,
    PolicyName,
    Trial,
    paired_summary,
    trial_summary,
    write_report,
)
from queuepilot.protocol import BackendTiming, TokenUsage, WorkerMeasurement
from queuepilot.scheduling import DispatchObservation, QueueObservation, SchedulingTrace
from queuepilot.simulation import Arrival, Record


def fixture_events() -> list[Event]:
    first = Arrival(0, 0.0, "a", "interactive", 10, 4, 0.6, 0.25, False)
    second = Arrival(1, 0.2, "b", "batch", 22, 5, 1.0, 0.5, True)
    return [
        Event(
            client=Record(
                first, "completed", 0.35, first_content=0.12, client_started=0.01
            ),
            expected_prompt_tokens=10,
            predicted_service_seconds=0.2,
            backend=WorkerMeasurement(
                TokenUsage(prompt_tokens=10, completion_tokens=3),
                BackendTiming(cache_n=0, prompt_ms=40, predicted_ms=150),
                queue_wait_seconds=0.03,
            ),
        ),
        Event(
            client=Record(
                second, "rejected", 0.23, reason="queue_full", client_started=0.21
            ),
            expected_prompt_tokens=22,
            predicted_service_seconds=0.4,
            backend=None,
        ),
    ]


def paired_trials(policies: tuple[PolicyName, ...] = POLICIES) -> list[Trial]:
    return [
        Trial(
            condition=condition,
            policy=policy,
            seed=1000,
            trace_sha256="a" * 64,
            window_seconds=0.5,
            offered_rate=4,
            events=fixture_events(),
        )
        for condition in CONDITIONS
        for policy in policies
    ]


def test_cpu_summary_uses_offered_denominator_and_verified_worker_tokens() -> None:
    trial = paired_trials()[0]
    summary = trial_summary(trial)
    assert summary["outcomes"] == {"completed": 1, "rejected": 1}
    assert summary["slo_share"] == 0.5
    assert summary["goodput_requests_per_second"] == 2
    assert summary["goodput_output_tokens_per_second"] == 6
    assert summary["tenant_completed_token_jain_index"] == 0.5
    trial.events[0].expected_prompt_tokens = 11
    with pytest.raises(ValueError, match="matching token usage"):
        trial_summary(trial)


def test_cpu_pairing_rejects_different_offers_even_with_the_same_digest() -> None:
    trials = paired_trials()
    assert (
        paired_summary(trials, [1000])["steady"]["slack_fair_vs"]["fifo"][
            "mean_goodput_difference"
        ]
        == 0
    )
    event = trials[0].events[1]
    event.client = replace(
        event.client, arrival=replace(event.client.arrival, time=0.22)
    )
    with pytest.raises(ValueError, match="changed the offered trace"):
        paired_summary(trials, [1000])


def test_cpu_summary_round_trips_optional_scheduling_diagnostics() -> None:
    trial = paired_trials()[0]
    assert "scheduling" not in trial_summary(trial)
    event = trial.events[0]
    event.scheduling = SchedulingTrace(
        queued=QueueObservation(0.03, -0.01),
        dispatch=DispatchObservation("cpu-1", 0.03, -0.01, 0.0),
    )
    event.client = replace(event.client, first_content=0.30)
    trial.events[1].scheduling = SchedulingTrace()
    restored = Trial.model_validate_json(trial.model_dump_json())
    assert trial_summary(restored)["scheduling"] == {
        "observed": 2,
        "queued": 1,
        "reserved": 1,
        "known_margin": 1,
        "negative_margin": 1,
        "negative_with_viable_alternative": 1,
        "negative_with_viable_alternative_and_slo_miss": 1,
    }


def test_deadline_cpu_plan_requires_frozen_settings_and_rotates_policies() -> None:
    reference = Path(__file__).resolve().parents[1] / "benchmarks" / "cpu-reference"
    legacy = Plan.model_validate_json((reference / "study-plan.json").read_bytes())
    assert legacy.policies == POLICIES
    assert legacy.policy_order(0, "steady") == POLICIES

    document = legacy.model_dump(mode="json")
    document["schema_version"] = 2
    with pytest.raises(ValidationError, match="DeadlineFair settings"):
        Plan.model_validate(document)
    holdout = json.loads((reference / "calibration.json").read_bytes())["holdout"]
    errors = holdout_errors(
        legacy.calibration, [CalibrationSample.model_validate(row) for row in holdout]
    )
    uncertainty = errors["calibrated_absolute_residual_p90_seconds"]
    assert uncertainty is not None and uncertainty > 0
    document["deadline_fair"] = {
        "deadline_fair_max_wait_seconds": 1.0,
        "deadline_fair_uncertainty_seconds": uncertainty,
    }
    plan = Plan.model_validate(document)
    assert plan.policies == DEADLINE_POLICIES
    assert tuple(plan.policy_order(index, "steady")[0] for index in range(6)) == (
        DEADLINE_POLICIES
    )
    assert plan.policy_order(0, "burst") == plan.policy_order(1, "steady")


def test_deadline_cpu_report_requires_every_policy_and_regenerates(
    tmp_path: Path,
) -> None:
    trials = paired_trials(DEADLINE_POLICIES)
    manifest = {
        "phase": "pilot",
        "plan": {"schema_version": 2, "requests": 2, "threads": 1},
        "seeds": [1000],
        "policies": DEADLINE_POLICIES,
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    raw = tmp_path / "trials.jsonl"
    raw.write_text(
        "\n".join(trial.model_dump_json() for trial in trials[:-1]), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="every expected condition, seed, and policy"):
        write_report(tmp_path)
    raw.write_text(
        "\n".join(trial.model_dump_json() for trial in trials), encoding="utf-8"
    )
    write_report(tmp_path)
    report, summary = tmp_path / "report.md", tmp_path / "summary.json"
    first_report, first_summary = report.read_bytes(), summary.read_bytes()
    write_report(tmp_path)
    assert report.read_bytes() == first_report and summary.read_bytes() == first_summary
    assert b"Positive differences favor DeadlineFair" in first_report
    result = json.loads(first_summary)
    assert set(result["burst"]["deadline_fair_vs"]) == set(DEADLINE_POLICIES[:-1])
