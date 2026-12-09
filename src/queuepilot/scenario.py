"""Portable, bounded inputs for the synthetic demo comparison."""

import argparse
import asyncio
import hashlib
import json
import math
from collections import Counter
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from queuepilot.benchmark import (
    DRAIN,
    PROFILE_BY_NAME,
    RATES,
    REQUESTS,
    SEEDS,
    WARMUP,
    routing,
)
from queuepilot.measurement import attained, summarize
from queuepilot.simulation import (
    CLASSES,
    Arrival,
    Workload,
    make_trace,
    simulate,
    trace_hash,
)

Policy = Literal["fifo", "slack-fair"]
Preset = Literal["burst", "steady"]
POLICIES: tuple[Policy, ...] = ("fifo", "slack-fair")
MAX_FILE_BYTES = 65_536
MAX_ARRIVALS = 256
SIMULATOR_VERSION: Literal["queuepilot-synthetic-v1"] = "queuepilot-synthetic-v1"
WORKLOADS = {item.name for item in CLASSES}


class Scenario(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, allow_inf_nan=False, hide_input_in_errors=True
    )

    schema_version: Literal[1]
    simulator_version: Literal["queuepilot-synthetic-v1"]
    worker_profile: Literal["mock-v1"]
    preset: Preset
    seed: int = Field(ge=0, le=2**32 - 1)
    arrivals: list[Arrival] = Field(min_length=1, max_length=MAX_ARRIVALS)
    workload_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    warmup_seconds: float = Field(ge=0, lt=60)
    window_end_seconds: float = Field(gt=0, le=60)
    drain_seconds: float = Field(gt=0, le=5)

    @model_validator(mode="after")
    def validate_arrivals(self) -> Self:
        if not self.warmup_seconds <= self.arrivals[-1].time < self.window_end_seconds:
            raise ValueError("the measurement window must include the final arrival")
        previous = 0.0
        for index, item in enumerate(self.arrivals):
            if not (
                item.id == index
                and previous <= item.time < self.window_end_seconds
                and item.tenant in {"a", "b"}
                and item.workload in WORKLOADS
                and 1 <= item.prompt <= 256
                and 1 <= item.output <= 64
                and 0 < item.ttft <= item.deadline <= 5
                and all(
                    math.isfinite(value)
                    for value in (item.time, item.deadline, item.ttft)
                )
            ):
                raise ValueError(
                    f"arrival {index} does not match synthetic workload limits"
                )
            previous = item.time
        if trace_hash(self.arrivals) != self.workload_sha256:
            raise ValueError("the workload checksum does not match the arrivals")
        return self


def make_scenario(preset: Preset) -> Scenario:
    workload, rate = (
        (Workload.BURSTY, RATES[1])
        if preset == "burst"
        else (Workload.STEADY, RATES[0])
    )
    arrivals = make_trace(SEEDS[0], REQUESTS, rate, workload)
    return Scenario(
        schema_version=1,
        simulator_version=SIMULATOR_VERSION,
        worker_profile="mock-v1",
        preset=preset,
        seed=SEEDS[0],
        arrivals=arrivals,
        workload_sha256=trace_hash(arrivals),
        warmup_seconds=WARMUP,
        window_end_seconds=arrivals[-1].time + 1 / rate,
        drain_seconds=DRAIN,
    )


def load_scenario(path: Path) -> Scenario:
    with path.open("rb") as stream:
        data = stream.read(MAX_FILE_BYTES + 1)
    if len(data) > MAX_FILE_BYTES:
        raise ValueError(f"scenario file exceeds {MAX_FILE_BYTES} bytes")
    return Scenario.model_validate_json(data)


async def run_scenario(
    scenario: Scenario, policies: tuple[Policy, ...]
) -> dict[str, Any]:
    start, end = scenario.warmup_seconds, scenario.window_end_seconds
    results = {}
    for name in policies:
        profile = PROFILE_BY_NAME[name]
        config = routing(profile, scenario.arrivals, scenario.drain_seconds)
        records = await simulate(
            scenario.arrivals,
            config,
            drain=scenario.drain_seconds,
            enforce_slo=profile.enforce_slo,
        )
        summary = summarize(records, start, end, simulation=True)
        tenants: dict[str, Counter[str]] = {"a": Counter(), "b": Counter()}
        for record in records:
            if start <= record.arrival.time < end:
                counts = tenants[record.arrival.tenant]
                counts["offered"] += 1
                counts[record.status] += 1
                if attained(record):
                    counts["within_slo"] += 1
        summary["tenants"] = {
            tenant: dict(counts) for tenant, counts in tenants.items()
        }
        events = json.dumps(
            [asdict(record) for record in records],
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        summary["events_sha256"] = hashlib.sha256(events.encode()).hexdigest()
        results[name] = summary
    return {
        "mode": "simulation",
        "queuepilot_version": version("queuepilot"),
        "simulator_version": scenario.simulator_version,
        "workload_sha256": scenario.workload_sha256,
        "measurement": {
            "seed": scenario.seed,
            "worker_profile": scenario.worker_profile,
            "warmup_seconds": scenario.warmup_seconds,
            "window_end_seconds": scenario.window_end_seconds,
            "drain_seconds": scenario.drain_seconds,
        },
        "policies": results,
    }


def compare_preset(preset: Preset) -> dict[str, Any]:
    scenario = make_scenario(preset)
    return {
        "scenario": scenario.model_dump(mode="json"),
        "result": asyncio.run(run_scenario(scenario, POLICIES)),
    }


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(prog="queuepilot replay-scenario")
    parser.add_argument("file", type=Path)
    parser.add_argument(
        "--policy", choices=POLICIES, help="default: compare both policies"
    )
    args = parser.parse_args(argv)
    try:
        scenario = load_scenario(args.file)
        result = asyncio.run(
            run_scenario(scenario, (args.policy,) if args.policy else POLICIES)
        )
    except (OSError, ValueError) as exc:
        parser.exit(1, f"queuepilot replay-scenario: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
