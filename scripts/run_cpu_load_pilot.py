"""Run or regenerate the paired Azure-shaped gateway load and tenant-mix pilot."""

import argparse
import asyncio
import gzip
import hashlib
import json
import random
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import fmean, stdev
from typing import Any

import httpx

from queuepilot.benchmark import runtime, write_json
from queuepilot.cpu_backend import verify, workers
from queuepilot.cpu_benchmark import (
    LAUNCH_LIMIT_SECONDS,
    LaunchLagError,
    Plan,
    Prepared,
    run_trial,
)
from queuepilot.cpu_calibration import ServiceLine, fit_line, warm_workers
from queuepilot.cpu_results import (
    PolicyName,
    Trial,
    contended_dispatch_fairness,
    trial_summary,
)
from queuepilot.cpu_workload import (
    ProfileName,
    load_profile,
    sample_targets,
    synthetic_request,
)
from queuepilot.measurement import percentile
from queuepilot.simulation import Arrival

PROFILES: tuple[ProfileName, ...] = ("code", "conversation")
LOADS = (
    ("underload", 0.60),
    ("near-capacity", 0.85),
    ("saturation", 1.0),
    ("overload", 1.20),
)
MIXES = {
    "balanced": (6, {"a": 1, "b": 1}),
    "weighted": (6, {"a": 1, "b": 3}),
    "heavy-hitter": (10, {"a": 1, "b": 1}),
}
POLICIES: tuple[PolicyName, ...] = ("weighted-drr", "deadline-fair")
SEEDS = (24211, 24212)
OFFERS = 12
MAXIMUM_PAIR_ATTEMPTS = 2


@dataclass(frozen=True, slots=True)
class Cell:
    profile: ProfileName
    load: str
    mix: str
    rate: float

    @property
    def label(self) -> str:
        return f"{self.profile}/{self.load}/{self.mix}"


def cells(capacity: dict[str, Any]) -> list[Cell]:
    return [
        Cell(
            profile, regime, mix, capacity[profile]["completions_per_second"] * fraction
        )
        for profile in PROFILES
        for regime, fraction in LOADS
        for mix in (MIXES if regime == "saturation" else ("balanced",))
    ]


def schedule(
    cell: Cell, seed: int, offers: int = OFFERS
) -> tuple[list[float], list[str]]:
    mix_a, _ = MIXES[cell.mix]
    offered_a = round(offers * mix_a / OFFERS)
    tenants = ["a"] * offered_a + ["b"] * (offers - offered_a)
    rng = random.Random(seed)
    rng.shuffle(tenants)
    times = sorted(rng.random() * offers / cell.rate for _ in range(offers))
    return times, tenants


async def prepare(
    client: httpx.AsyncClient,
    endpoint: str,
    source: Path,
    cell: Cell,
    seed: int,
    plan: Plan,
    predictor: ServiceLine,
    *,
    offers: int = OFFERS,
) -> tuple[list[Prepared], str]:
    times, tenants = schedule(cell, seed, offers)
    targets = sample_targets(load_profile(source, cell.profile), seed, offers)
    rows = []
    for index, (time, tenant, target) in enumerate(
        zip(times, tenants, targets, strict=True)
    ):
        body = await synthetic_request(client, endpoint, target, seed * 100 + index)
        arrival = Arrival(
            index,
            time,
            tenant,
            "interactive",
            target.prompt,
            target.output,
            plan.interactive_deadline,
            plan.interactive_first_text,
            False,
        )
        rows.append(
            Prepared(
                arrival,
                body,
                max(0.001, predictor.seconds(target.prompt + target.output)),
            )
        )
    document = [
        (asdict(row.arrival), row.request.model_dump(mode="json"), row.prediction)
        for row in rows
    ]
    sha = hashlib.sha256(
        json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
    )
    return rows, sha.hexdigest()


def settings(
    source: Path, legacy: Path
) -> tuple[dict[str, Any], dict[ProfileName, Any], dict[ProfileName, Any]]:
    capacity = json.loads((source / "workload-capacity.json").read_bytes())
    holdout = json.loads((source / "workload-smoke.json").read_bytes())
    if len({capacity["seed"], holdout["seed"], *SEEDS}) != len(SEEDS) + 2:
        raise ValueError("Pilot, calibration, and uncertainty seeds must be disjoint")
    base = Plan.model_validate_json(legacy.read_bytes()).model_dump(mode="json")
    plans, predictors = {}, {}
    for profile in PROFILES:
        rows = [
            row
            for lane in capacity["profiles"][profile]["worker_measurements"]
            for row in lane
        ]
        line = fit_line(
            [row["prompt"] + row["output"] for row in rows],
            [row["service_seconds"] for row in rows],
        )
        residuals = [
            abs(line.seconds(row["prompt"] + row["output"]) - row["service_seconds"])
            for row in holdout["profiles"][profile]
        ]
        base["interactive_first_text"] = 1.5
        base["interactive_deadline"] = 3.0
        base["deadline_fair"] = {
            "deadline_fair_max_wait_seconds": 1.0,
            "deadline_fair_uncertainty_seconds": percentile(residuals, 0.90),
        }
        plans[profile] = Plan.model_validate(base).model_dump(mode="json")
        predictors[profile] = line.model_dump(mode="json")
    return capacity, plans, predictors


async def run(args: argparse.Namespace) -> None:
    server, model = args.server.resolve(strict=True), args.model.resolve(strict=True)
    backend = verify(server, model)
    source, output = args.source, args.output
    capacity, plans, predictors = settings(source, args.base_plan)
    matrix = cells(capacity["profiles"])
    manifest = {
        "schema_version": 1,
        "runtime": runtime(),
        "backend": backend,
        "input_sha256": {
            name: hashlib.sha256((source / name).read_bytes()).hexdigest()
            for name in ("source.json", "workload-capacity.json", "workload-smoke.json")
        },
        "cells": [asdict(cell) for cell in matrix],
        "mixes": MIXES,
        "policies": POLICIES,
        "seeds": SEEDS,
        "offers_per_trial": OFFERS,
        "maximum_pair_attempts": MAXIMUM_PAIR_ATTEMPTS,
        "launch_lag_p95_limit_seconds": LAUNCH_LIMIT_SECONDS,
        "predictors": predictors,
        "plans": plans,
    }
    output.mkdir(parents=True)
    write_json(output / "manifest.json", manifest)
    async with (
        workers(server, model, plans["code"]["threads"], output) as endpoints,
        httpx.AsyncClient(trust_env=False, timeout=15) as client,
    ):
        with (
            (output / "trials.jsonl").open("w", encoding="utf-8") as raw,
            (output / "invalid-pairs.jsonl").open("w", encoding="utf-8") as invalid,
        ):
            for cell_index, cell in enumerate(matrix):
                plan = Plan.model_validate(plans[cell.profile])
                predictor = ServiceLine.model_validate(predictors[cell.profile])
                _, weights = MIXES[cell.mix]
                for seed_index, seed in enumerate(SEEDS):
                    trace, digest = await prepare(
                        client, endpoints[0], source, cell, seed, plan, predictor
                    )
                    order = (
                        POLICIES
                        if (cell_index + seed_index) % 2 == 0
                        else POLICIES[::-1]
                    )
                    for attempt in range(1, MAXIMUM_PAIR_ATTEMPTS + 1):
                        block = []
                        try:
                            for policy in order:
                                await warm_workers(client, endpoints)
                                trial = await run_trial(
                                    plan,
                                    trace,
                                    endpoints,
                                    policy,
                                    "steady",
                                    seed,
                                    cell.rate,
                                    OFFERS / cell.rate,
                                    digest,
                                    weights=weights,
                                )
                                block.append(trial.model_dump(mode="json"))
                        except LaunchLagError as error:
                            invalid.write(
                                json.dumps(
                                    {
                                        "cell": cell.label,
                                        "seed": seed,
                                        "attempt": attempt,
                                        "reason": str(error),
                                        "completed_trials": block,
                                        "rejected_trial": error.trial.model_dump(
                                            mode="json"
                                        ),
                                    }
                                )
                                + "\n"
                            )
                            invalid.flush()
                            if attempt == MAXIMUM_PAIR_ATTEMPTS:
                                raise
                        else:
                            for row in block:
                                raw.write(
                                    json.dumps({"cell": cell.label, "trial": row})
                                    + "\n"
                                )
                            raw.flush()
                            print(
                                f"{cell.label} seed {seed}: paired trials complete",
                                flush=True,
                            )
                            break
    report(output)


def report(output: Path) -> None:
    manifest = json.loads((output / "manifest.json").read_bytes())
    source = output / "trials.jsonl"
    if source.exists():
        raw = source.read_text(encoding="utf-8")
    else:
        with gzip.open(output / "trials.jsonl.gz", "rt", encoding="utf-8") as stream:
            raw = stream.read()
    trials = {}
    for line in raw.splitlines():
        entry = json.loads(line)
        trial = Trial.model_validate(entry["trial"])
        key = (entry["cell"], trial.seed, trial.policy)
        if key in trials:
            raise ValueError(f"Duplicate pilot trial {key}")
        trials[key] = trial
    expected = {
        (Cell(**cell).label, seed, policy)
        for cell in manifest["cells"]
        for seed in manifest["seeds"]
        for policy in manifest["policies"]
    }
    if trials.keys() != expected:
        raise ValueError("Pilot archive does not match the frozen matrix")
    lines = [
        "# Azure-shaped CPU gateway pilot",
        "",
        "Two workload profiles, four balanced load levels, and two additional tenant mixes at saturation. Each cell uses two paired seeds and the same open-loop offers for both policies.",
        "",
        "Goodput is requests meeting both SLOs per offered-window second. Tenant SLO rates use all the tenant's offers. Contention fairness is Jain's index over weighted estimated work reserved while both tenants were queued. Cells without contention have no fairness estimate.",
        "",
        "| Workload | Load | Mix | Offers/s | WDRR goodput | DeadlineFair goodput | Paired delta | WDRR / DeadlineFair fairness |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    results = {}
    for document in manifest["cells"]:
        cell = Cell(**document)
        _, weights = manifest["mixes"][cell.mix]
        by_policy: dict[str, list[Trial]] = {
            policy: [] for policy in manifest["policies"]
        }
        for seed in manifest["seeds"]:
            pair = [trials[cell.label, seed, policy] for policy in manifest["policies"]]
            left, right = pair
            if (
                left.trace_sha256 != right.trace_sha256
                or [e.client.arrival for e in left.events]
                != [e.client.arrival for e in right.events]
                or any(
                    len(t.events) != manifest["offers_per_trial"]
                    or t.offered_rate != cell.rate
                    or t.window_seconds != manifest["offers_per_trial"] / cell.rate
                    for t in pair
                )
            ):
                raise ValueError(f"Mismatched offers for {cell.label} seed {seed}")
            for trial in pair:
                by_policy[trial.policy].append(trial)
        summaries = {
            policy: [trial_summary(trial, weights) for trial in rows]
            for policy, rows in by_policy.items()
        }
        for rows in summaries.values():
            if any(
                row["launch_lag_p95_seconds"] > manifest["launch_lag_p95_limit_seconds"]
                for row in rows
            ):
                raise ValueError(f"Invalid launch timing in {cell.label}")
        fairness = {
            policy: contended_dispatch_fairness(rows, weights)
            for policy, rows in by_policy.items()
        }
        baseline, deadline = (
            [row["goodput_requests_per_second"] for row in summaries[policy]]
            for policy in POLICIES
        )
        deltas = [a - b for a, b in zip(deadline, baseline, strict=True)]
        results[cell.label] = {
            "runs": summaries,
            "contention_fairness": fairness,
            "paired_goodput_deltas": dict(zip(manifest["seeds"], deltas, strict=True)),
            "paired_goodput_sample_sd": stdev(deltas),
        }
        fair_text = [
            "n/a"
            if row is None or row["weighted_jain"] is None
            else f"{row['weighted_jain']:.3f}"
            for row in fairness.values()
        ]
        lines.append(
            f"| {cell.profile} | {cell.load} | {cell.mix} | {cell.rate:.3f} | "
            f"{fmean(baseline):.3f} | {fmean(deadline):.3f} | {fmean(deltas):+.3f} | {' / '.join(fair_text)} |"
        )
    lines += [
        "",
        "## Saturation tenant SLO share",
        "",
        "| Workload | Mix | Policy | Tenant A | Tenant B |",
        "| --- | --- | --- | ---: | ---: |",
    ]
    for document in manifest["cells"]:
        cell = Cell(**document)
        if cell.load == "saturation":
            for policy, rows in results[cell.label]["runs"].items():
                a, b = [
                    fmean(row["tenants"][tenant]["slo_share"] for row in rows)
                    for tenant in ("a", "b")
                ]
                lines.append(
                    f"| {cell.profile} | {cell.mix} | {policy} | {a:.1%} | {b:.1%} |"
                )
    lines += [
        "",
        "This exploratory pilot has two paired seeds per cell. Use the seed deltas and sample standard deviations to plan a larger study. The sweep does not determine a policy recommendation.",
    ]
    (output / "report.md").write_bytes(("\n".join(lines) + "\n").encode())
    write_json(output / "summary.json", results)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    for name in ("server", "model", "source", "base-plan", "output"):
        parser.add_argument(f"--{name}", type=Path)
    args = parser.parse_args()
    if args.report is not None:
        report(args.report)
    elif any(
        path is None
        for path in (args.server, args.model, args.source, args.base_plan, args.output)
    ):
        parser.error("provide all run inputs or --report")
    else:
        asyncio.run(run(args))


if __name__ == "__main__":
    main()
