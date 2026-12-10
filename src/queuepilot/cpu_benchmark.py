"""Run a paired real-worker CPU evaluation from the QueuePilot CLI."""

import argparse
import asyncio
import hashlib
import json
import os
import secrets
from dataclasses import asdict, dataclass, replace
from itertools import permutations
from pathlib import Path
from statistics import fmean, median
from subprocess import SubprocessError
from typing import Any, Literal

import httpx
import uvicorn
from pydantic import BaseModel, ConfigDict, Field, model_validator

from queuepilot.admission import AccessConfig, SLOProfile, TenantConfig
from queuepilot.benchmark import runtime, write_json
from queuepilot.cpu_backend import CONTEXT, MODEL, tokenize, verify, workers
from queuepilot.cpu_calibration import (
    Calibration,
    WorkClass,
    holdout_errors,
    measure_calibration,
    request_body,
    warm_workers,
)
from queuepilot.cpu_results import (
    CONDITIONS,
    DEADLINE_POLICIES,
    POLICIES,
    WEIGHTS,
    Condition,
    Event,
    PolicyName,
    Trial,
    trial_summary,
    write_report,
)
from queuepilot.demo import WorkerServer, bind_socket, serve_workers
from queuepilot.gateway import create_app
from queuepilot.protocol import (
    ChatRequest,
    InferenceExperiment,
    WorkerMeasurement,
    WorkEstimate,
)
from queuepilot.replay import replay
from queuepilot.routing import RoutingConfig, WorkerBackend, WorkerConfig
from queuepilot.scheduling import QueuePolicy, SchedulingTrace
from queuepilot.simulation import Arrival, Workload, make_trace

POLICY_ORDERS = tuple(permutations(POLICIES))
QUEUE_CAPACITY = 8
DRAIN = 3.5
LAUNCH_LIMIT_SECONDS = 0.060


class LaunchLagError(ValueError):
    """The load generator exceeded the timing limit for this trial."""

    def __init__(self, message: str, trial: Trial) -> None:
        super().__init__(message)
        self.trial = trial


class DeadlineSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    deadline_fair_max_wait_seconds: float = Field(gt=0)
    deadline_fair_uncertainty_seconds: float = Field(ge=0)


class Plan(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    schema_version: Literal[1, 2] = 1
    threads: int = Field(ge=1, le=32)
    trials: int = Field(ge=2, le=60)
    requests: int = Field(ge=12, le=96)
    steady_rate: float = Field(gt=0, le=100)
    burst_rate: float = Field(gt=0, le=100)
    interactive_first_text: float = Field(gt=0, le=3)
    interactive_deadline: float = Field(gt=0, le=3)
    batch_first_text: float = Field(gt=0, le=3)
    batch_deadline: float = Field(gt=0, le=3)
    calibration: Calibration
    deadline_fair: DeadlineSettings | None = None

    @model_validator(mode="after")
    def check_windows(self) -> "Plan":
        if (self.schema_version == 2) != (self.deadline_fair is not None):
            raise ValueError(
                "DeadlineFair settings are required only in plan version 2"
            )
        if (
            self.interactive_first_text > self.interactive_deadline
            or self.batch_first_text > self.batch_deadline
        ):
            raise ValueError(
                "First-text targets must fit inside their end-to-end deadline"
            )
        return self

    @property
    def policies(self) -> tuple[PolicyName, ...]:
        return POLICIES if self.schema_version == 1 else DEADLINE_POLICIES

    def policy_order(
        self, seed_index: int, condition: Condition
    ) -> tuple[PolicyName, ...]:
        index = seed_index + CONDITIONS.index(condition)
        if self.schema_version == 1:
            return POLICY_ORDERS[index % len(POLICY_ORDERS)]
        policies = self.policies
        start = index % len(policies)
        return policies[start:] + policies[:start]


@dataclass(frozen=True, slots=True)
class Prepared:
    arrival: Arrival
    request: ChatRequest
    prediction: float


def credentials(
    plan: Plan, weights: dict[str, int]
) -> tuple[dict[str, str], AccessConfig]:
    keys = {tenant: secrets.token_hex(32) for tenant in weights}
    return keys, AccessConfig(
        admin_sha256=hashlib.sha256(secrets.token_bytes(32)).hexdigest(),
        profiles=(
            SLOProfile(id="interactive", deadline_seconds=plan.interactive_deadline),
            SLOProfile(
                id="batch", deadline_seconds=plan.batch_deadline, background=True
            ),
        ),
        tenants=tuple(
            TenantConfig(
                id=tenant,
                key_sha256=hashlib.sha256(key.encode()).hexdigest(),
                weight=weights[tenant],
                max_requests=8,
                profiles=("interactive", "batch"),
            )
            for tenant, key in keys.items()
        ),
    )


async def prepare_trace(
    client: httpx.AsyncClient,
    endpoint: str,
    plan: Plan,
    seed: int,
    condition: Condition,
) -> tuple[list[Prepared], float, float, str]:
    rate = plan.steady_rate if condition == "steady" else plan.burst_rate
    workload = Workload.STEADY if condition == "steady" else Workload.BURSTY
    arrivals = make_trace(seed, plan.requests, rate, workload)
    prepared = []
    for item in arrivals:
        kind: WorkClass = (
            "batch" if item.background or item.id % 5 == 4 else "interactive"
        )
        body = request_body(kind, seed * 100 + item.id)
        count = await tokenize(client, endpoint, body)
        row = replace(
            item,
            workload=kind,
            prompt=count,
            output=body.max_tokens,
            background=kind == "batch",
            deadline=plan.batch_deadline
            if kind == "batch"
            else plan.interactive_deadline,
            ttft=plan.batch_first_text
            if kind == "batch"
            else plan.interactive_first_text,
        )
        prepared.append(Prepared(row, body, plan.calibration.predict(kind, count)))
    payload = [
        {"arrival": asdict(p.arrival), "request": p.request.model_dump(mode="json")}
        for p in prepared
    ]
    trace_sha = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return prepared, rate, arrivals[-1].time + 1 / rate, trace_sha


async def run_trial(
    plan: Plan,
    prepared: list[Prepared],
    endpoints: tuple[str, str],
    policy: PolicyName,
    condition: Condition,
    seed: int,
    rate: float,
    window: float,
    trace_sha: str,
    *,
    weights: dict[str, int] | None = None,
) -> Trial:
    tenant_weights = WEIGHTS if weights is None else weights
    keys, access = credentials(plan, tenant_weights)
    config = RoutingConfig(
        workers=tuple(
            WorkerConfig(
                id=f"cpu-{index}",
                endpoint=endpoint,
                model=MODEL,
                backend=WorkerBackend.LLAMA_CPP,
                context_tokens=CONTEXT,
                max_concurrency=1,
            )
            for index, endpoint in enumerate(endpoints, 1)
        ),
        queue_policy=QueuePolicy(policy),
        queue_capacity=QUEUE_CAPACITY,
        queue_timeout=max(plan.interactive_deadline, plan.batch_deadline),
        max_admitted=QUEUE_CAPACITY + len(endpoints),
        max_work=2600,
        reject_infeasible=False,
        access=access,
    )
    if plan.deadline_fair is not None:
        config = config.model_copy(update=plan.deadline_fair.model_dump())
    by_text = {entry.request.messages[0].content: entry for entry in prepared}
    by_id = {entry.arrival.id: entry for entry in prepared}
    observations: dict[str, WorkerMeasurement] = {}
    scheduling: dict[str, SchedulingTrace] = {}

    def estimate(body: ChatRequest) -> WorkEstimate:
        entry = by_text.get(body.messages[0].content)
        if entry is None or body != entry.request:
            return WorkEstimate(body.estimated_work())
        return WorkEstimate(entry.arrival.prompt + body.max_tokens, entry.prediction)

    def request_for(item: Arrival) -> dict[str, Any]:
        return by_id[item.id].request.model_dump(mode="json")

    app = create_app(
        routing=config,
        response_timeout=5.0,
        experiment=InferenceExperiment(
            estimate,
            observations.__setitem__,
            allow_late_completion=True,
            observe_scheduling=scheduling.__setitem__,
        ),
    )
    server = WorkerServer(
        uvicorn.Config(app, log_level="warning", timeout_graceful_shutdown=4)
    )
    with bind_socket(0) as listener:
        port = listener.getsockname()[1]
        async with serve_workers([(server, listener)]):
            records = await replay(
                [entry.arrival for entry in prepared],
                port,
                DRAIN,
                keys,
                request_for=request_for,
            )
    trial = Trial(
        condition=condition,
        policy=policy,
        seed=seed,
        trace_sha256=trace_sha,
        offered_rate=rate,
        window_seconds=window,
        events=[
            Event(
                client=replace(record, output=0),
                expected_prompt_tokens=record.arrival.prompt,
                predicted_service_seconds=by_id[record.arrival.id].prediction,
                backend=observations.get(f"queuepilot-replay-{record.arrival.id}"),
                scheduling=scheduling.get(f"queuepilot-replay-{record.arrival.id}"),
            )
            for record in records
        ],
    )
    summary = trial_summary(trial, tenant_weights)
    if summary["launch_lag_p95_seconds"] > LAUNCH_LIMIT_SECONDS:
        raise LaunchLagError(
            f"Launch lag exceeded {LAUNCH_LIMIT_SECONDS * 1000:g} ms for {condition}/{seed}/{policy}",
            trial,
        )
    return trial


async def calibrate(
    client: httpx.AsyncClient,
    endpoints: tuple[str, str],
    args: argparse.Namespace,
    output: Path,
) -> Plan:
    calibration, train, holdout = await measure_calibration(client, endpoints)
    capacity = 2 / fmean(row.service_seconds for row in train)
    by_kind = {
        kind: median(row.service_seconds for row in train if row.kind == kind)
        for kind in ("interactive", "batch")
    }
    plan = Plan(
        threads=args.threads,
        trials=args.trials,
        requests=args.requests,
        steady_rate=round(min(100, capacity * 0.50), 3),
        burst_rate=round(min(100, capacity * 0.92), 3),
        interactive_first_text=max(0.15, min(2, by_kind["interactive"] * 0.95)),
        interactive_deadline=max(0.3, min(3, by_kind["interactive"] * 2.1)),
        batch_first_text=max(0.3, min(2, by_kind["batch"] * 1.5)),
        batch_deadline=max(0.6, min(3, by_kind["batch"] * 2.8)),
        calibration=calibration,
    )
    write_json(
        output / "calibration.json",
        {
            "sample_counts": {"train": len(train), "holdout": len(holdout)},
            "holdout_errors": holdout_errors(calibration, holdout),
            "estimated_two_worker_capacity_requests_per_second": capacity,
            "train": [row.model_dump(mode="json") for row in train],
            "holdout": [row.model_dump(mode="json") for row in holdout],
        },
    )
    return plan


async def run(args: argparse.Namespace) -> None:
    server, model = args.server.resolve(strict=True), args.model.resolve(strict=True)
    backend = verify(server, model)
    plan = Plan.model_validate_json(args.plan.read_bytes()) if args.plan else None
    output: Path = args.output
    output.mkdir(parents=True)
    phase = "primary" if plan is not None and not args.pilot else "pilot"
    threads = plan.threads if plan else args.threads
    async with (
        workers(server, model, threads, output) as endpoints,
        httpx.AsyncClient(trust_env=False, timeout=12) as client,
    ):
        if plan is None:
            plan = await calibrate(client, endpoints, args, output)
        first_seed = 700 if phase == "pilot" else 1000
        seeds = list(
            range(first_seed, first_seed + (2 if phase == "pilot" else plan.trials))
        )
        document = plan.model_dump(mode="json", exclude_none=True)
        manifest = {
            "schema_version": 1,
            "scheduling_diagnostics_version": 2,
            "phase": phase,
            "runtime": runtime(),
            "backend": backend,
            "workers": {
                "count": len(endpoints),
                "gpu_layers": 0,
                "context_size": CONTEXT,
                "slots_per_worker": 1,
                "threads_per_worker": threads,
                "cache_prompt": False,
            },
            "admission": {
                "reject_infeasible": False,
                "max_admitted": QUEUE_CAPACITY + len(endpoints),
                "max_work": 2600,
                "tenant_limits": 8,
                "queue_capacity": QUEUE_CAPACITY,
                "tenant_weights": WEIGHTS,
            },
            "drain_seconds": DRAIN,
            "worker_response_timeout_seconds": 5.0,
            "allow_late_completion": True,
            "launch_lag_limit_seconds": LAUNCH_LIMIT_SECONDS,
            "warmup": "one unmeasured uncached interactive completion per worker before each trial",
            "plan": document,
            "policies": plan.policies,
            "seeds": seeds,
        }
        write_json(output / "study-plan.json", document)
        write_json(output / "manifest.json", manifest)
        print(
            f"{phase}: {len(seeds)} paired seeds, {plan.requests} offers per trial, {plan.steady_rate:g}/{plan.burst_rate:g} nominal req/s",
            flush=True,
        )
        with (output / "trials.jsonl").open("w", encoding="utf-8") as stream:
            for index, seed in enumerate(seeds):
                for condition in CONDITIONS:
                    prepared, rate, window, trace_sha = await prepare_trace(
                        client, endpoints[0], plan, seed, condition
                    )
                    for policy in plan.policy_order(index, condition):
                        await warm_workers(client, endpoints)
                        trial = await run_trial(
                            plan,
                            prepared,
                            endpoints,
                            policy,
                            condition,
                            seed,
                            rate,
                            window,
                            trace_sha,
                        )
                        stream.write(trial.model_dump_json() + "\n")
                        stream.flush()
                    print(f"Completed {condition} seed {seed}", flush=True)
    write_report(output)


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(prog="queuepilot cpu-bench", description=__doc__)
    parser.add_argument(
        "--server", type=Path, help="absolute path to pinned llama-server"
    )
    parser.add_argument("--model", type=Path, help="path to pinned Qwen GGUF")
    parser.add_argument("--output", type=Path, help="new run directory")
    parser.add_argument(
        "--plan",
        type=Path,
        help="run primary evaluation from the pilot's study-plan.json",
    )
    parser.add_argument(
        "--pilot",
        action="store_true",
        help="repeat the two pilot seeds with a supplied frozen plan",
    )
    parser.add_argument(
        "--trials",
        type=int,
        default=12,
        help="paired seeds per condition in the generated primary plan",
    )
    parser.add_argument(
        "--requests",
        type=int,
        default=18,
        help="offers per trial in the generated plan",
    )
    parser.add_argument(
        "--threads", type=int, default=max(1, min(4, (os.cpu_count() or 2) // 2))
    )
    parser.add_argument(
        "--report",
        type=Path,
        help="regenerate output from a saved manifest and trials.jsonl",
    )
    args = parser.parse_args(argv)
    try:
        if args.report is not None:
            write_report(args.report)
            return
        if args.server is None or args.model is None or args.output is None:
            parser.error("provide --server, --model and --output, or use --report")
        if not args.plan and not (
            1 <= args.threads <= 32
            and 2 <= args.trials <= 60
            and 12 <= args.requests <= 96
        ):
            parser.error("use 1–32 threads, 2–60 trials, and 12–96 requests")
        asyncio.run(run(args))
    except (
        OSError,
        httpx.HTTPError,
        ValueError,
        KeyError,
        RuntimeError,
        SubprocessError,
    ) as exc:
        parser.exit(1, f"queuepilot cpu-bench: {exc}\n")
