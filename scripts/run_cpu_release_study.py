"""Run the frozen v0.4 CPU study or regenerate its report offline."""

import argparse
import asyncio
import gzip
import hashlib
import json
from pathlib import Path
from statistics import fmean
from typing import Any

import httpx

from queuepilot.benchmark import runtime, write_json
from queuepilot.cpu_backend import verify, workers
from queuepilot.cpu_benchmark import (
    LAUNCH_LIMIT_SECONDS,
    LaunchLagError,
    Plan,
    run_trial,
)
from queuepilot.cpu_calibration import ServiceLine, warm_workers
from queuepilot.cpu_results import (
    PolicyName,
    Trial,
    contended_dispatch_fairness,
    pooled_cpu_metrics,
    trial_summary,
)
from queuepilot.measurement import bootstrap_interval
from scripts.run_cpu_load_pilot import MIXES, Cell, prepare

BASELINE: PolicyName = "weighted-drr"
CANDIDATE: PolicyName = "deadline-fair"


def expected_blocks(
    study: dict[str, Any],
) -> list[tuple[dict[str, Any], int, list[PolicyName]]]:
    return [
        (
            cell,
            seed,
            cell["full_policy_set"]
            if index < cell["full_policy_seeds"]
            else [BASELINE, CANDIDATE],
        )
        for cell in study["cells"]
        for index, seed in enumerate(cell["seeds"])
    ]


def write_block(path: Path, block: dict[str, Any]) -> None:
    pending = path.with_suffix(".tmp")
    write_json(pending, block)
    pending.replace(path)


async def run(args: argparse.Namespace) -> None:
    study = json.loads(args.study_plan.read_bytes())
    server, model = args.server.resolve(strict=True), args.model.resolve(strict=True)
    backend = verify(server, model)
    if backend != study["backend"]:
        raise ValueError("The backend differs from the frozen study")
    for name, sha in study["input_sha256"].items():
        if hashlib.sha256((args.source / name).read_bytes()).hexdigest() != sha:
            raise ValueError(f"The workload input changed: {name}")
    site = runtime()
    if not site["source_clean"]:
        raise ValueError("Run the frozen study from a clean checkout")
    output = args.output
    manifest = {"study": study, "runtime": site, "backend": backend}
    manifest_path = output / "manifest.json"
    if manifest_path.exists():
        if json.loads(manifest_path.read_bytes()) != manifest:
            raise ValueError("Resume requires the original study and environment")
    else:
        output.mkdir(parents=True)
        write_json(manifest_path, manifest)
    journal = output / "blocks"
    journal.mkdir(exist_ok=True)
    invalid = output / "invalid"
    invalid.mkdir(exist_ok=True)
    blocks = expected_blocks(study)
    async with (
        workers(server, model, study["threads"], output) as endpoints,
        httpx.AsyncClient(trust_env=False, timeout=15) as client,
    ):
        for index, (spec, seed, policies) in enumerate(blocks):
            path = journal / f"{index:03d}.json"
            if path.exists():
                continue
            cell = Cell(**spec["cell"])
            plan = Plan.model_validate(study["plans"][cell.profile])
            predictor = ServiceLine.model_validate(study["predictors"][cell.profile])
            offers = study["offers_per_trial"]
            prepared, digest = await prepare(
                client,
                endpoints[0],
                args.source,
                cell,
                seed,
                plan,
                predictor,
                offers=offers,
            )
            offset = index % len(policies)
            order = policies[offset:] + policies[:offset]
            for attempt in range(1, study["maximum_attempts"] + 1):
                invalid_path = invalid / f"{index:03d}-{attempt}.json"
                if invalid_path.exists():
                    continue
                block: dict[str, Any] = {"cell": cell.label, "seed": seed, "trials": []}
                try:
                    for policy in order:
                        await warm_workers(client, endpoints)
                        trial = await run_trial(
                            plan,
                            prepared,
                            endpoints,
                            policy,
                            "steady",
                            seed,
                            cell.rate,
                            offers / cell.rate,
                            digest,
                            weights=MIXES[cell.mix][1],
                        )
                        block["trials"].append(trial.model_dump(mode="json"))
                except LaunchLagError as error:
                    block.update(
                        reason=str(error),
                        rejected_trial=error.trial.model_dump(mode="json"),
                    )
                    write_block(invalid_path, block)
                except (OSError, httpx.TransportError) as error:
                    block.update(
                        reason=f"Infrastructure error: {type(error).__name__}: {error}"
                    )
                    write_block(invalid_path, block)
                else:
                    write_block(path, block)
                    print(
                        f"{index + 1}/{len(blocks)} {cell.label} seed {seed}: {len(policies)} valid trials",
                        flush=True,
                    )
                    break
            if not path.exists():
                raise RuntimeError(
                    f"Retry limit exhausted for {cell.label} seed {seed}"
                )
    for directory, name in ((journal, "blocks"), (invalid, "invalid")):
        with (output / f"{name}.jsonl").open(
            "w", encoding="utf-8", newline="\n"
        ) as stream:
            for path in sorted(directory.glob("*.json")):
                stream.write(
                    json.dumps(json.loads(path.read_bytes()), sort_keys=True) + "\n"
                )
    report(output)


def aging_share(trial: Trial, seconds: float) -> float:
    return sum(
        event.client.status == "expired"
        or (
            event.scheduling is not None
            and event.scheduling.dispatch is not None
            and event.scheduling.dispatch.queue_wait_seconds > seconds
        )
        for event in trial.events
    ) / len(trial.events)


def paired_metrics(
    baseline: Trial, candidate: Trial, weights: dict[str, int], age: float
) -> dict[str, Any]:
    left, right = (trial_summary(t, weights) for t in (baseline, candidate))
    fairness = [
        contended_dispatch_fairness([t], weights) for t in (baseline, candidate)
    ]
    left_fair, right_fair = [
        None if item is None else item["weighted_jain"] for item in fairness
    ]
    return {
        "goodput_delta": right["goodput_requests_per_second"]
        - left["goodput_requests_per_second"],
        "tenant_slo_deltas": {
            tenant: right["tenants"][tenant]["slo_share"]
            - left["tenants"][tenant]["slo_share"]
            for tenant in weights
        },
        "aging_delta": aging_share(candidate, age) - aging_share(baseline, age),
        "fairness_delta": right_fair - left_fair
        if right_fair is not None and left_fair is not None
        else None,
        "contention_reservations": [
            0 if item is None else item["reservations"] for item in fairness
        ],
    }


def decision(
    pairs: list[dict[str, Any]], baseline: float, guards: dict[str, Any]
) -> dict[str, Any]:
    deltas = [pair["goodput_delta"] for pair in pairs]
    mean = fmean(deltas)
    interval = bootstrap_interval(deltas)
    fairness = [
        pair["fairness_delta"] for pair in pairs if pair["fairness_delta"] is not None
    ]
    counts = [sum(pair["contention_reservations"][i] for pair in pairs) for i in (0, 1)]
    tenant_slo = {
        tenant: fmean(pair["tenant_slo_deltas"][tenant] for pair in pairs)
        for tenant in pairs[0]["tenant_slo_deltas"]
    }
    aging = fmean(pair["aging_delta"] for pair in pairs)
    relative = mean / baseline if baseline > 0 else None
    checks = {
        "relative_goodput": relative is not None
        and relative >= guards["relative_goodput"],
        "goodput_interval": interval[0] > 0,
        "tenant_slo": min(tenant_slo.values()) >= -guards["max_tenant_slo_loss"],
        "aging": aging <= guards["max_aging_increase"],
        "fairness": len(fairness) >= guards["min_fairness_seed_pairs"]
        and min(counts) >= guards["min_contended_reservations"]
        and fmean(fairness) >= -guards["max_fairness_loss"],
    }
    return {
        "promote": all(checks.values()),
        "checks": checks,
        "mean_goodput_delta": mean,
        "relative_goodput_delta": relative,
        "goodput_ci95": interval,
        "tenant_slo_deltas": tenant_slo,
        "aging_delta": aging,
        "fairness_delta": fmean(fairness) if fairness else None,
        "fairness_seed_pairs": len(fairness),
        "contention_reservations": counts,
    }


def load_lines(output: Path, name: str) -> list[dict[str, Any]]:
    plain = output / f"{name}.jsonl"
    if plain.exists():
        return [
            json.loads(line) for line in plain.read_text(encoding="utf-8").splitlines()
        ]
    with gzip.open(output / f"{name}.jsonl.gz", "rt", encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def report(output: Path) -> None:
    study = json.loads((output / "manifest.json").read_bytes())["study"]
    blocks = load_lines(output, "blocks")
    expected = expected_blocks(study)
    offers = study["offers_per_trial"]
    guards = study["guardrails"]
    grouped: dict[str, Any] = {}
    for (spec, seed, policies), block in zip(expected, blocks, strict=True):
        cell = Cell(**spec["cell"])
        trials = {row["policy"]: Trial.model_validate(row) for row in block["trials"]}
        if (cell.label, seed) != (block["cell"], block["seed"]) or (
            set(trials) != set(policies) or len(trials) != len(block["trials"])
        ):
            raise ValueError("Result block changed the frozen trial matrix")
        first = trials[BASELINE]
        weights = MIXES[cell.mix][1]
        for trial in trials.values():
            if (
                trial.seed != seed
                or trial.offered_rate != cell.rate
                or trial.window_seconds != offers / cell.rate
                or len(trial.events) != offers
                or trial.trace_sha256 != first.trace_sha256
                or [e.client.arrival for e in trial.events]
                != [e.client.arrival for e in first.events]
                or trial_summary(trial, weights)["launch_lag_p95_seconds"]
                > LAUNCH_LIMIT_SECONDS
            ):
                raise ValueError(
                    f"Invalid or unmatched trial for {cell.label} seed {seed}"
                )
        group = grouped.setdefault(
            cell.label, {"pairs": {}, "trials": {}, "all_policy_runs": {}}
        )
        group["pairs"][seed] = paired_metrics(
            first, trials[CANDIDATE], weights, guards["age_seconds"]
        )
        for policy, trial in trials.items():
            group["trials"].setdefault(policy, []).append(trial)
            if len(policies) > 2:
                group["all_policy_runs"].setdefault(policy, []).append(
                    trial_summary(trial, weights)
                )
    lines = [
        "# QueuePilot v0.4 CPU study",
        "",
        "Goodput counts requests meeting both SLOs per offered-window second. Seed pairs define the 95% bootstrap interval.",
        "",
        "| Cell | Paired seeds | WDRR goodput | DeadlineFair goodput | Delta and paired 95% interval |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for label, group in grouped.items():
        trials = group.pop("trials")
        group["metrics"] = {
            policy: pooled_cpu_metrics(items) for policy, items in trials.items()
        }
        baseline, candidate = (
            fmean(
                trial_summary(trial)["goodput_requests_per_second"]
                for trial in trials[policy]
            )
            for policy in (BASELINE, CANDIDATE)
        )
        gate = decision(list(group["pairs"].values()), baseline, guards)
        group["comparison"] = gate
        low, high = gate["goodput_ci95"]
        lines.append(
            f"| {label} | {len(group['pairs'])} | {baseline:.3f} | {candidate:.3f} | "
            f"{gate['mean_goodput_delta']:+.3f} [{low:+.3f}, {high:+.3f}] |"
        )
    primary = grouped[study["primary_cell"]]["comparison"]
    lines += ["", "## Primary promotion checks", ""]
    lines += [
        f"- {name.replace('_', ' ').capitalize()} — {'met' if passed else 'unmet'}"
        for name, passed in primary["checks"].items()
    ]
    lines += [
        f"- Paired fairness observations — {primary['fairness_seed_pairs']} seeds with contention observations for both policies.",
        "",
        (
            "DeadlineFair met the frozen promotion criteria on the primary condition."
            if primary["promote"]
            else "DeadlineFair remains experimental. Use WDRR as the reference when tenant weighting is required."
        ),
        "",
        "## Secondary six-policy comparison",
        "",
        "This exploratory subset uses the first six primary seeds and a matched input set for all six policies.",
        "",
        "| Policy | Seeds | Mean goodput (req/s) | Mean offered goodput share |",
        "| --- | ---: | ---: | ---: |",
    ]
    for policy, rows in grouped[study["primary_cell"]]["all_policy_runs"].items():
        lines.append(
            f"| {policy} | {len(rows)} | {fmean(row['goodput_requests_per_second'] for row in rows):.3f} | "
            f"{fmean(row['slo_share'] for row in rows):.1%} |"
        )
    lines += [
        "",
        "The raw archive includes every offer. The summary contains paired guardrail observations, "
        "request-level pooled latency summaries, and offered-denominator outcomes.",
        "",
    ]
    (output / "report.md").write_bytes("\n".join(lines).encode())
    write_json(output / "summary.json", grouped)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    for name in ("server", "model", "source", "study-plan", "output"):
        parser.add_argument(f"--{name}", type=Path)
    args = parser.parse_args()
    if args.report:
        report(args.report)
    elif any(
        path is None
        for path in (args.server, args.model, args.source, args.study_plan, args.output)
    ):
        parser.error("provide all run inputs or --report")
    else:
        asyncio.run(run(args))


if __name__ == "__main__":
    main()
