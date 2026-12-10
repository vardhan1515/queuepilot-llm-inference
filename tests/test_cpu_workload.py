from pathlib import Path

from queuepilot.cpu_backend import CONTEXT
from queuepilot.cpu_workload import (
    OUTPUT_MAX,
    OUTPUT_MIN,
    PROMPT_MAX,
    PROMPT_MIN,
    load_profile,
    sample_targets,
)


def test_azure_profiles_load_and_generate_deterministic_bounded_targets() -> None:
    source = Path(__file__).resolve().parents[1] / "benchmarks" / "cpu-workloads"
    code = load_profile(source, "code")
    conversation = load_profile(source, "conversation")
    assert len(code) == 6359 and len(conversation) == 6298
    targets = sample_targets(code, 24001, 18)
    assert targets == sample_targets(code, 24001, 18)
    assert targets != sample_targets(conversation, 24001, 18)
    assert all(target.prompt + target.output <= CONTEXT for target in targets)


def test_mapping_bounds_preserve_source_pair_for_audit() -> None:
    low = sample_targets([(0, 0)], 1, 1)[0]
    high = sample_targets([(100000, 100000)], 1, 1)[0]
    assert (low.prompt, low.output) == (PROMPT_MIN, OUTPUT_MIN)
    assert (high.prompt, high.output) == (PROMPT_MAX, OUTPUT_MAX)
    assert (high.source_prompt, high.source_output) == (100000, 100000)
