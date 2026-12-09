import argparse
import asyncio
import gzip
import json
import math
import os
import platform
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import fmean
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from queuepilot.measurement import (
    bootstrap_interval,
    percentile,
    recovery_seconds,
    summarize,
)
from queuepilot.protocol import MODEL
from queuepilot.replay import replay
from queuepilot.routing import RoutingConfig, RoutingPolicy, WorkerConfig
from queuepilot.scheduling import OverloadPolicy, QueuePolicy
from queuepilot.simulation import (
    SERVICES,
    Arrival,
    Record,
    Workload,
    make_trace,
    simulate,
    trace_hash,
)


@dataclass(frozen=True, slots=True)
class Profile:
    name: str
    worker: RoutingPolicy
    queue: QueuePolicy = QueuePolicy.FIFO
    overload: OverloadPolicy = OverloadPolicy.DEFER
    capped_unbounded: bool = False
    enforce_slo: bool = True
    count_cost: bool = False


PROFILES = (
    Profile("fifo", RoutingPolicy.FIXED),
    Profile("round-robin", RoutingPolicy.ROUND_ROBIN),
    Profile("least-inflight", RoutingPolicy.LEAST_INFLIGHT),
    Profile("least-estimated-work", RoutingPolicy.LEAST_ESTIMATED_WORK),
    Profile("weighted-drr", RoutingPolicy.FIXED, QueuePolicy.WEIGHTED_DRR),
    Profile(
        "request-count-drr",
        RoutingPolicy.FIXED,
        QueuePolicy.WEIGHTED_DRR,
        count_cost=True,
    ),
    Profile("slack-fair", RoutingPolicy.FIXED, QueuePolicy.SLACK_FAIR),
    Profile(
        "capped-unbounded",
        RoutingPolicy.FIXED,
        capped_unbounded=True,
        enforce_slo=False,
    ),
    Profile("bounded-no-slo", RoutingPolicy.FIXED, enforce_slo=False),
    Profile(
        "background-shedding",
        RoutingPolicy.FIXED,
        overload=OverloadPolicy.SHED_BACKGROUND,
    ),
)
PROFILE_BY_NAME = {profile.name: profile for profile in PROFILES}
REQUESTS = 96
RATES = (24.0, 72.0)
SEEDS = (11, 29, 47, 61, 89)
WARMUP = 0.25
DRAIN = 1.25


def runtime() -> dict[str, Any]:
    try:
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL
        ).strip()
        source_clean = (
            subprocess.run(
                [
                    "git",
                    "diff",
                    "--quiet",
                    "HEAD",
                    "--",
                    "src",
                    "pyproject.toml",
                    "uv.lock",
                ],
                check=False,
            ).returncode
            == 0
        )
        untracked = subprocess.check_output(
            ["git", "ls-files", "--others", "--exclude-standard", "src"], text=True
        )
    except (OSError, subprocess.SubprocessError):
        commit, source_clean, untracked = None, None, ""
    return {
        "git_sha": commit,
        "source_clean": source_clean and not untracked,
        "python": platform.python_version(),
        "os": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "logical_cpus": os.cpu_count(),
    }


def routing(profile: Profile, trace: list[Arrival], drain: float) -> RoutingConfig:
    workers = tuple(
        WorkerConfig(
            id=f"mock-{index + 1}",
            endpoint=f"http://127.0.0.1:{8001 + index}",
            model=MODEL,
            max_concurrency=slots,
            context_tokens=context,
        )
        for index, (slots, context) in enumerate(((1, 144), (2, 256), (1, 192)))
    )
    return RoutingConfig(
        workers=workers,
        policy=profile.worker,
        queue_policy=profile.queue,
        overload=profile.overload,
        queue_capacity=len(trace) if profile.capped_unbounded else 12,
        fairness_cost="requests" if profile.count_cost else "estimated-work",
        deficit_quantum=1 if profile.count_cost else 16,
        queue_timeout=trace[-1].time + drain + 1 if profile.capped_unbounded else 0.18,
        max_admitted=None if profile.capped_unbounded else 16,
        max_work=None if profile.capped_unbounded else 2400,
    )


def run_manifest(
    trace: list[Arrival],
    seed: int,
    rate: float,
    workload: Workload,
    warmup: float,
    drain: float,
    environment: dict[str, Any],
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "runtime": environment,
        "model": MODEL,
        "model_revision": "queuepilot-mock-v1",
        "seed": seed,
        "trace_sha256": trace_hash(trace),
        "workload": workload.value,
        "offered_rate": rate,
        "request_count": len(trace),
        "warmup_seconds": warmup,
        "arrival_window_end_seconds": trace[-1].time + 1 / rate,
        "drain_seconds": drain,
    }


def simulation_manifest(
    profile: Profile,
    trace: list[Arrival],
    manifest: dict[str, Any],
    config: RoutingConfig,
) -> dict[str, Any]:
    start, end = manifest["warmup_seconds"], manifest["arrival_window_end_seconds"]
    drain = manifest["drain_seconds"]
    loss = manifest["workload"] == Workload.WORKER_LOSS.value
    return {
        **manifest,
        "run_id": manifest.get("run_id")
        or str(
            uuid5(
                NAMESPACE_URL,
                f"queuepilot:{manifest['runtime'].get('git_sha')}:{manifest['trace_sha256']}:{profile.name}:{start}:{end}:{drain}",
            )
        ),
        "mode": "simulation",
        "backend": "discrete-event mock v1",
        "profile": profile.name,
        "routing": config.model_dump(mode="json"),
        "services": [asdict(service) for service in SERVICES],
        "enforce_slo": profile.enforce_slo,
        "fault_injected_at_seconds": trace[-1].time / 2 if loss else None,
    }


async def simulation_run(
    profile: Profile,
    trace: list[Arrival],
    manifest: dict[str, Any],
    *,
    isolated: bool = False,
) -> tuple[list[Record], dict[str, Any], dict[str, Any]]:
    drain = manifest["drain_seconds"]
    config = routing(profile, trace, drain)
    loss = manifest["workload"] == Workload.WORKER_LOSS.value
    records = await simulate(
        trace, config, drain=drain, worker_loss=loss, enforce_slo=profile.enforce_slo
    )
    start, end = manifest["warmup_seconds"], manifest["arrival_window_end_seconds"]
    summary = summarize(records, start, end, simulation=True)
    summary["recovery_seconds"] = (
        recovery_seconds(records, trace[-1].time / 2, end) if loss else None
    )
    if isolated and not loss:
        slowdown = {}
        for tenant in ("a", "b"):
            solo = await simulate(
                [arrival for arrival in trace if arrival.tenant == tenant],
                config,
                drain=drain,
                enforce_slo=profile.enforce_slo,
            )
            shared_p95, solo_p95 = (
                percentile(
                    [
                        row.terminal - row.arrival.time
                        for row in observations
                        if row.arrival.tenant == tenant
                        and start <= row.arrival.time < end
                        and row.status == "completed"
                    ],
                    0.95,
                )
                for observations in (records, solo)
            )
            slowdown[tenant] = (
                shared_p95 / solo_p95 if shared_p95 is not None and solo_p95 else None
            )
        summary["tenant_p95_slowdown"] = slowdown
    manifest = simulation_manifest(profile, trace, manifest, config)
    return records, manifest, summary


def write_json(path: Path, value: Any) -> None:
    path.write_text(
        json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def write_records(path: Path, records: list[Record]) -> None:
    with path.open("w", encoding="utf-8") as output:
        for record in records:
            output.write(
                json.dumps(asdict(record), sort_keys=True, allow_nan=False) + "\n"
            )


async def single(args: argparse.Namespace) -> None:
    trace = make_trace(args.seed, args.requests, args.rate, args.workload)
    manifest = run_manifest(
        trace, args.seed, args.rate, args.workload, args.warmup, args.drain, runtime()
    )
    if args.warmup >= manifest["arrival_window_end_seconds"]:
        raise ValueError("Warm-up must leave a positive observation window")
    if args.command == "simulate":
        records, manifest, summary = await simulation_run(
            PROFILE_BY_NAME[args.profile], trace, manifest
        )
    else:
        keys = {
            key: os.environ[name]
            for key, name in (
                ("a", "QUEUEPILOT_BENCH_KEY_A"),
                ("b", "QUEUEPILOT_BENCH_KEY_B"),
            )
            if name in os.environ
        }
        if keys and len(keys) != 2:
            raise ValueError(
                "Provide both benchmark tenant keys or use the anonymous localhost demo"
            )
        records = await replay(trace, args.port, args.drain, keys)
        manifest.update(
            run_id=str(uuid4()),
            mode="live-http",
            backend="localhost mock over SSE",
            gateway_port=args.port,
            per_tenant_keys=bool(keys),
            fault_injected_at_seconds=None,
        )
        summary = summarize(
            records,
            args.warmup,
            manifest["arrival_window_end_seconds"],
            simulation=False,
        )
    args.output.mkdir(parents=True, exist_ok=False)
    write_json(args.output / "manifest.json", manifest)
    write_json(args.output / "summary.json", summary)
    write_records(args.output / "events.jsonl", records)
    print(json.dumps({"output": str(args.output), "summary": summary}, sort_keys=True))


async def sweep(output: Path) -> None:
    output.mkdir(parents=True, exist_ok=False)
    environment = runtime()
    rows = []
    with (
        (output / "runs.jsonl.gz").open("wb") as raw,
        gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as artifact,
    ):
        for scenario in Workload:
            for rate in RATES:
                for seed in SEEDS:
                    trace = make_trace(seed, REQUESTS, rate, scenario)
                    manifest = run_manifest(
                        trace, seed, rate, scenario, WARMUP, DRAIN, environment
                    )
                    for profile in PROFILES:
                        records, complete, summary = await simulation_run(
                            profile, trace, manifest, isolated=True
                        )
                        row = {
                            "workload": scenario.value,
                            "rate": rate,
                            "seed": seed,
                            "policy": profile.name,
                            "trace_sha256": complete["trace_sha256"],
                            "summary": summary,
                        }
                        rows.append(row)
                        artifact.write(
                            (
                                json.dumps(
                                    {
                                        "manifest": complete,
                                        "summary": summary,
                                        "events": [
                                            asdict(record) for record in records
                                        ],
                                    },
                                    sort_keys=True,
                                    allow_nan=False,
                                )
                                + "\n"
                            ).encode()
                        )
    write_json(
        output / "summary.json",
        {"runtime": environment, "seed_set": SEEDS, "runs": rows},
    )
    (output / "report.md").write_text(report(rows, environment), encoding="utf-8")
    print(f"Wrote {len(rows)} runs to {output}")


def report(rows: list[dict[str, Any]], environment: dict[str, Any]) -> str:
    lines = [
        "# QueuePilot synthetic benchmark",
        "",
        f"Source revision `{environment['git_sha']}`. CPython {environment['python']} on {environment['os']}.",
        "",
        "Discrete-event CPU simulation with three heterogeneous mock workers. The numbers below describe the simulation.",
        f"All policies used paired seeds {', '.join(map(str, SEEDS))}, {REQUESTS} arrivals per run, {WARMUP:g} s warm-up, and {DRAIN:g} s maximum drain. The interval is a 95% paired bootstrap across seeds.",
        "",
        "| Workload | Offered rate | FIFO goodput | SlackFair goodput | Paired vs FIFO | Paired vs least work |",
        "| --- | ---: | ---: | ---: | --- | --- |",
    ]
    for workload in Workload:
        for rate in RATES:
            selected = [
                row
                for row in rows
                if row["workload"] == workload.value and row["rate"] == rate
            ]
            baseline, slack, work = (
                [
                    row["summary"]["goodput_requests_per_second"]
                    for row in selected
                    if row["policy"] == policy
                ]
                for policy in ("fifo", "slack-fair", "least-estimated-work")
            )
            lines.append(
                f"| {workload.value} | {rate:g} | {fmean(baseline):.2f} | {fmean(slack):.2f} | {paired(baseline, slack)} | {paired(work, slack)} |"
            )
    lines.extend(
        (
            "",
            "Goodput is requests meeting both latency objectives per second of the observation window. Offered requests that were rejected, expired, failed, or unfinished cannot contribute to goodput.",
            "",
        )
    )
    lines.extend(
        (
            "## High-load policy breakdown",
            "",
            "Each row gives the mean across five seeds at 72 requests/s within that workload.",
            "",
            "| Workload | Policy | Goodput | Completed | Rejected | p95 E2E (ms) | Weighted fairness |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
        )
    )
    for workload in Workload:
        for profile in PROFILES:
            metrics = [
                row["summary"]
                for row in rows
                if row["workload"] == workload.value
                and row["rate"] == RATES[-1]
                and row["policy"] == profile.name
            ]
            lines.append(
                f"| {workload.value} | {profile.name} | {display_mean([item['goodput_requests_per_second'] for item in metrics])} | "
                f"{display_mean([float(item['completed']) for item in metrics])} | {display_mean([item['rejection_rate'] for item in metrics], 100, '%')} | "
                f"{display_mean([item['e2e_seconds']['p95'] for item in metrics], 1000)} | {display_mean([item['weighted_service_fairness'] for item in metrics])} |"
            )
    lines.extend(
        (
            "",
            "A dash indicates insufficient observations. The raw summary also includes per-class attainment, queue waiting, TPOT, per-tenant slowdown when an isolated pair exists, and measured recovery windows.",
            "",
        )
    )
    return "\n".join(lines)


def paired(baseline: list[float], policy: list[float]) -> str:
    deltas = [right - left for left, right in zip(baseline, policy, strict=True)]
    low, high = bootstrap_interval(deltas)
    return f"{fmean(deltas):+.2f} [{low:+.2f}, {high:+.2f}]"


def display_mean(values: list[float | None], scale: int = 1, suffix: str = "") -> str:
    available = [value for value in values if value is not None]
    return f"{scale * fmean(available):.2f}{suffix}" if available else "–"


def main() -> None:
    parser = argparse.ArgumentParser(description="QueuePilot local experiment runner")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("simulate", "replay"):
        command = commands.add_parser(name)
        command.add_argument("--output", type=Path, required=True)
        command.add_argument("--seed", type=int, default=SEEDS[0])
        command.add_argument("--requests", type=int, default=REQUESTS)
        command.add_argument("--rate", type=float, default=RATES[0])
        command.add_argument(
            "--workload", type=Workload, choices=list(Workload), default=Workload.BURSTY
        )
        command.add_argument("--warmup", type=float, default=WARMUP)
        command.add_argument("--drain", type=float, default=DRAIN)
        if name == "simulate":
            command.add_argument("--profile", choices=PROFILE_BY_NAME, default="fifo")
        else:
            command.add_argument("--port", type=int, default=8000)
    batch = commands.add_parser("sweep")
    batch.add_argument("--output", type=Path, required=True)
    compare = commands.add_parser("compare")
    compare.add_argument("runs", type=Path, nargs=2)
    args = parser.parse_args()
    try:
        if args.command == "sweep":
            asyncio.run(sweep(args.output))
        elif args.command == "compare":
            left, right = (
                json.loads((path / "manifest.json").read_text(encoding="utf-8"))
                for path in args.runs
            )
            for field in (
                "trace_sha256",
                "mode",
                "warmup_seconds",
                "drain_seconds",
                "arrival_window_end_seconds",
            ):
                if left[field] != right[field]:
                    parser.error(f"comparison requires the same {field}")
            summaries = {
                str(path): json.loads(
                    (path / "summary.json").read_text(encoding="utf-8")
                )
                for path in args.runs
            }
            print(json.dumps(summaries, indent=2, sort_keys=True))
        else:
            if (
                args.requests < 1
                or not all(
                    math.isfinite(value)
                    for value in (args.rate, args.warmup, args.drain)
                )
                or args.rate <= 0
                or args.warmup < 0
                or args.drain <= 0
            ):
                parser.error(
                    "use positive requests, rate and drain, and a nonnegative warm-up"
                )
            if args.command == "replay" and not 1 <= args.port <= 65535:
                parser.error("port must be between 1 and 65535")
            asyncio.run(single(args))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
