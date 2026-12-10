import json
from pathlib import Path

import pytest

from scripts.run_cpu_release_study import decision, expected_blocks

STUDY = json.loads(
    (
        Path(__file__).resolve().parents[1] / "benchmarks/cpu-v040/study-plan.json"
    ).read_bytes()
)


def test_frozen_study_uses_disjoint_seeds_and_matched_baselines() -> None:
    blocks = expected_blocks(STUDY)
    assert len(blocks) == 36 and sum(len(policies) for _, _, policies in blocks) == 96
    assert len({seed for _, seed, _ in blocks}) == 36
    assert not set(seed for _, seed, _ in blocks).intersection(
        [STUDY["training_seed"], STUDY["uncertainty_seed"], *STUDY["pilot_seeds"]]
    )
    assert all(
        {"weighted-drr", "deadline-fair"}.issubset(policies)
        for _, _, policies in blocks
    )


def test_promotion_gate_requires_tenant_and_matched_fairness_observations() -> None:
    pair = {
        "goodput_delta": 0.10,
        "tenant_slo_deltas": {"a": 0.01, "b": -0.03},
        "aging_delta": 0.04,
        "fairness_delta": -0.02,
        "contention_reservations": [3, 3],
    }
    guards = STUDY["guardrails"]
    result = decision([pair] * 8, 1.0, guards)
    assert result["promote"]
    assert result["goodput_ci95"] == pytest.approx((0.10, 0.10))
    sparse = decision([pair] * 7 + [{**pair, "fairness_delta": None}], 1.0, guards)
    assert not sparse["promote"] and not sparse["checks"]["fairness"]
    adverse = decision(
        [{**pair, "tenant_slo_deltas": {"a": 0.0, "b": -0.06}}] * 8, 1.0, guards
    )
    assert not adverse["promote"] and not adverse["checks"]["tenant_slo"]
