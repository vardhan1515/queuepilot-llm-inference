"""Serialize and independently regenerate summaries for the real-worker study."""

import gzip
import json
from collections import Counter
from pathlib import Path
from statistics import fmean, median
from typing import Any, Literal

from pydantic import BaseModel, Field

from queuepilot.benchmark import write_json
from queuepilot.measurement import attained, bootstrap_interval, latency, percentile
from queuepilot.protocol import WorkerMeasurement
from queuepilot.scheduling import SchedulingTrace
from queuepilot.simulation import Record, trace_hash

Condition = Literal["steady", "burst"]
PolicyName = Literal[
    "fifo", "weighted-drr", "slack-fair", "edf", "least-slack", "deadline-fair"
]
CONDITIONS: tuple[Condition, ...] = ("steady", "burst")
POLICIES: tuple[PolicyName, ...] = ("fifo", "weighted-drr", "slack-fair")
DEADLINE_POLICIES: tuple[PolicyName, ...] = (
    *POLICIES,
    "edf",
    "least-slack",
    "deadline-fair",
)
WEIGHTS = {"a": 2, "b": 1}


class Event(BaseModel):
    client: Record
    expected_prompt_tokens: int
    predicted_service_seconds: float
    backend: WorkerMeasurement | None
    scheduling: SchedulingTrace | None = None


class Trial(BaseModel):
    condition: Condition
    policy: PolicyName
    seed: int
    trace_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    window_seconds: float = Field(gt=0, allow_inf_nan=False)
    offered_rate: float = Field(gt=0, allow_inf_nan=False)
    events: list[Event]


def scheduling_summary(events: list[Event]) -> dict[str, int] | None:
    counts: Counter[str] = Counter()
    for event in events:
        if (trace := event.scheduling) is None:
            continue
        counts["observed"] += 1
        if trace.queued is not None:
            counts["queued"] += 1
        if (decision := trace.dispatch) is None:
            continue
        counts["reserved"] += 1
        if (margin := decision.predicted_finish_margin_seconds) is None:
            continue
        counts["known_margin"] += 1
        if margin < 0:
            counts["negative_margin"] += 1
            if (
                alternative := decision.best_alternative_margin_seconds
            ) is not None and alternative >= 0:
                counts["negative_with_viable_alternative"] += 1
                if not attained(event.client):
                    counts["negative_with_viable_alternative_and_slo_miss"] += 1
    return dict(counts) if counts else None


def trial_summary(
    trial: Trial, weights: dict[str, int] | None = None
) -> dict[str, Any]:
    events = trial.events
    records = [event.client for event in events]
    if (
        not records
        or len({row.arrival.id for row in records}) != len(records)
        or any(not 0 <= row.arrival.time < trial.window_seconds for row in records)
        or any(
            row.status
            not in {
                "completed",
                "rejected",
                "expired",
                "failed",
                "incomplete",
                "cancelled",
            }
            for row in records
        )
    ):
        raise ValueError(
            "Trial must include one event for each offered request in its arrival window"
        )
    completed = [event for event in events if event.client.status == "completed"]
    for event in completed:
        backend = event.backend
        if (
            backend is None
            or backend.usage.prompt_tokens != event.expected_prompt_tokens
            or backend.timings.cache_n
        ):
            raise ValueError(
                "Completed CPU requests must have matching token usage and an uncached timing observation"
            )
        if event.client.first_content is None or event.client.client_started is None:
            raise ValueError(
                "Completed CPU requests must have first-text and client-start observations"
            )
    good = [event for event in completed if attained(event.client)]
    scheduled_lag = [
        row.client_started - row.arrival.time
        for row in records
        if row.client_started is not None
    ]
    if len(scheduled_lag) != len(records):
        raise ValueError("Every offered CPU request needs a launch observation")
    tenant_metrics: dict[str, dict[str, float | int | None]] = {}
    for tenant, weight in (WEIGHTS if weights is None else weights).items():
        count = sum(row.arrival.tenant == tenant for row in records)
        tenant_good = sum(event.client.arrival.tenant == tenant for event in good)
        tokens = sum(
            event.backend.usage.prompt_tokens + event.backend.usage.completion_tokens
            for event in completed
            if event.client.arrival.tenant == tenant and event.backend is not None
        )
        tenant_metrics[tenant] = {
            "offered": count,
            "within_slo": tenant_good,
            "slo_share": tenant_good / count if count else None,
            "goodput_requests_per_second": tenant_good / trial.window_seconds,
            "completed_backend_tokens": tokens,
            "normalized_completed_tokens": tokens / weight,
        }
    normalized = [
        float(row["normalized_completed_tokens"] or 0)
        for row in tenant_metrics.values()
    ]
    squares = sum(value**2 for value in normalized)
    service_errors = [
        100
        * abs(event.predicted_service_seconds - event.backend.timings.service_seconds)
        / event.backend.timings.service_seconds
        for event in completed
        if event.backend is not None and event.backend.timings.service_seconds > 0
    ]
    summary: dict[str, Any] = {
        "offered": len(records),
        "outcomes": dict(Counter(row.status for row in records)),
        "completed": len(completed),
        "slo_completions": len(good),
        "slo_share": len(good) / len(records),
        "goodput_requests_per_second": len(good) / trial.window_seconds,
        "goodput_output_tokens_per_second": sum(
            event.backend.usage.completion_tokens
            for event in good
            if event.backend is not None
        )
        / trial.window_seconds,
        "rejection_share": sum(row.status == "rejected" for row in records)
        / len(records),
        "first_text_p95_seconds": percentile(
            [
                row.first_content - row.client_started
                for row in (event.client for event in completed)
                if row.first_content is not None and row.client_started is not None
            ],
            0.95,
        ),
        "completed_p95_seconds": percentile(
            [
                row.terminal - row.client_started
                for row in (event.client for event in completed)
                if row.client_started is not None
            ],
            0.95,
        ),
        "launch_lag_p95_seconds": percentile(scheduled_lag, 0.95),
        "service_prediction_ape_p50_percent": percentile(service_errors, 0.50),
        "tenant_completed_token_jain_index": sum(normalized) ** 2
        / (len(normalized) * squares)
        if squares
        else None,
        "tenants": tenant_metrics,
    }
    if (scheduling := scheduling_summary(events)) is not None:
        summary["scheduling"] = scheduling
    return summary


def paired_summary(
    trials: list[Trial],
    expected_seeds: list[int],
    policies: tuple[PolicyName, ...] = POLICIES,
) -> dict[str, Any]:
    if not expected_seeds or len(set(expected_seeds)) != len(expected_seeds):
        raise ValueError(
            "An evaluation must declare a nonempty set of unique trial seeds"
        )
    grouped = {(row.condition, row.seed, row.policy): row for row in trials}
    expected = {
        (condition, seed, policy)
        for condition in CONDITIONS
        for seed in expected_seeds
        for policy in policies
    }
    if len(grouped) != len(trials) or grouped.keys() != expected:
        raise ValueError(
            "Run does not contain exactly one trial for every expected condition, seed, and policy"
        )
    reference = policies[-1]
    comparison_key = reference.replace("-", "_") + "_vs"
    result: dict[str, Any] = {}
    for condition in CONDITIONS:
        rows: dict[str, list[dict[str, Any]]] = {policy: [] for policy in policies}
        for seed in expected_seeds:
            pair = [grouped[condition, seed, policy] for policy in policies]
            if (
                len(
                    {
                        (
                            trial.trace_sha256,
                            trial.window_seconds,
                            trial.offered_rate,
                            len(trial.events),
                            trace_hash(
                                [event.client.arrival for event in trial.events]
                            ),
                        )
                        for trial in pair
                    }
                )
                != 1
            ):
                raise ValueError(
                    "A paired comparison changed the offered trace or measurement window"
                )
            for trial in pair:
                rows[trial.policy].append(trial_summary(trial))
        deltas = {}
        for baseline in policies[:-1]:
            differences = [
                candidate["goodput_requests_per_second"]
                - other["goodput_requests_per_second"]
                for candidate, other in zip(
                    rows[reference], rows[baseline], strict=True
                )
            ]
            deltas[baseline] = {
                "mean_goodput_difference": fmean(differences),
                "median_goodput_difference": median(differences),
                "paired_bootstrap_95": bootstrap_interval(differences)
                if len(differences) > 1
                else None,
                "per_seed_difference": dict(
                    zip(expected_seeds, differences, strict=True)
                ),
            }
        result[condition] = {"policy_runs": rows, comparison_key: deltas}
    return result


def pooled_cpu_metrics(trials: list[Trial]) -> dict[str, Any]:
    records = [event.client for trial in trials for event in trial.events]
    outcomes = Counter(record.status for record in records)
    first_text, end_to_end = [], []
    for record in records:
        if record.status == "completed":
            assert (
                record.client_started is not None and record.first_content is not None
            )
            first_text.append(record.first_content - record.client_started)
            end_to_end.append(record.terminal - record.client_started)
    return {
        "completion_latency_samples": len(first_text),
        "pooled_first_text_seconds": latency(first_text),
        "pooled_end_to_end_seconds": latency(end_to_end),
        "offered_outcome_shares": {
            status: outcomes[status] / len(records)
            for status in (
                "completed",
                "rejected",
                "expired",
                "failed",
                "incomplete",
                "cancelled",
            )
        },
    }


def contended_dispatch_fairness(
    trials: list[Trial], weights: dict[str, int] | None = None
) -> dict[str, Any] | None:
    work: Counter[str] = Counter()
    reservations = 0
    for trial in trials:
        for event in trial.events:
            decision = (
                event.scheduling.dispatch if event.scheduling is not None else None
            )
            if decision is None:
                continue
            if decision.competing_tenants is None:
                return None
            if decision.competing_tenants:
                arrival = event.client.arrival
                work[arrival.tenant] += arrival.prompt + arrival.output
                reservations += 1
    by_weight = {
        tenant: work[tenant] / weight
        for tenant, weight in (WEIGHTS if weights is None else weights).items()
    }
    return {
        "reservations": reservations,
        "estimated_work_by_tenant": dict(work),
        "weighted_jain": sum(by_weight.values()) ** 2
        / (len(by_weight) * sum(value**2 for value in by_weight.values()))
        if reservations
        else None,
    }


def fmt(value: float | None, scale: float = 1.0) -> str:
    return "n/a" if value is None else f"{scale * value:.3f}"


def mean_present(values: list[float | None]) -> float | None:
    available = [value for value in values if value is not None]
    return fmean(available) if available else None


def write_report(directory: Path) -> None:
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    raw = directory / "trials.jsonl"
    source = (
        raw.open(encoding="utf-8")
        if raw.is_file()
        else gzip.open(directory / "trials.jsonl.gz", "rt", encoding="utf-8")
    )
    with source as stream:
        trials = [Trial.model_validate_json(line) for line in stream]
    if any(len(trial.events) != manifest["plan"]["requests"] for trial in trials):
        raise ValueError("An offered cohort differs from the manifest request count")
    seeds = manifest["seeds"]
    plan_version = manifest["plan"].get("schema_version", 1)
    if plan_version not in (1, 2):
        raise ValueError("Unsupported CPU study plan version")
    policies = POLICIES if plan_version == 1 else DEADLINE_POLICIES
    if manifest.get("policies", list(POLICIES)) != list(policies):
        raise ValueError(
            "The manifest policy list does not match its study plan version"
        )
    result = paired_summary(trials, seeds, policies)
    reference = "SlackFair" if plan_version == 1 else "DeadlineFair"
    comparison_key = policies[-1].replace("-", "_") + "_vs"
    if plan_version == 2:
        for condition, group in result.items():
            group["pooled_metrics"] = {}
            for policy in policies:
                pool = [
                    trial
                    for trial in trials
                    if trial.condition == condition and trial.policy == policy
                ]
                metrics = pooled_cpu_metrics(pool)
                metrics["contended_dispatch_fairness"] = contended_dispatch_fairness(
                    pool
                )
                group["pooled_metrics"][policy] = metrics
    write_json(directory / "summary.json", result)
    lines = [
        "# QueuePilot real CPU scheduling evaluation",
        "",
        f"{manifest['phase'].title()} on two identical local llama.cpp workers with {manifest['plan']['threads']} threads and one slot each.",
        f"{len(seeds)} paired seeds per condition. Each policy sees the same offered workload and admission limits.",
        "",
        "Goodput counts requests meeting both the first-text and end-to-end objectives per second of the arrival window.",
        (
            "P95 values are averaged trial-level percentiles for completed requests. Rejections use all offered requests."
            if plan_version == 1
            else "Latency quantiles pool completed requests across seeds. Outcome shares use all offered requests."
        ),
        "The token fairness index uses weight-normalized prompt and output tokens for completed requests across the entire offered cohort.",
        "",
        (
            "| Condition | Policy | Goodput (req/s) | SLO share (%) | Rejected (%) | First text P95 (ms) | Completed P95 (ms) | Token fairness | Tenant A within-SLO (%) | Tenant B within-SLO (%) |"
            if plan_version == 1
            else "| Condition | Policy | Goodput (req/s) | SLO share (%) | Rejected (%) | Pooled first text P95 (ms) | Pooled E2E P95 (ms) | Token fairness | Tenant A within-SLO (%) | Tenant B within-SLO (%) |"
        ),
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    performance_columns = (
        ("goodput_requests_per_second", 1),
        ("slo_share", 100),
        ("rejection_share", 100),
    )
    for condition, group in result.items():
        for policy, summaries in group["policy_runs"].items():
            values = [
                fmt(mean_present([row[key] for row in summaries]), scale)
                for key, scale in performance_columns
            ]
            if plan_version == 1:
                values += [
                    fmt(mean_present([row[key] for row in summaries]), 1000)
                    for key in ("first_text_p95_seconds", "completed_p95_seconds")
                ]
            else:
                pooled = group["pooled_metrics"][policy]
                values += [
                    fmt(pooled[key]["p95"], 1000)
                    for key in (
                        "pooled_first_text_seconds",
                        "pooled_end_to_end_seconds",
                    )
                ]
            values.append(
                fmt(
                    mean_present(
                        [row["tenant_completed_token_jain_index"] for row in summaries]
                    )
                )
            )
            values += [
                fmt(
                    mean_present(
                        [row["tenants"][tenant]["slo_share"] for row in summaries]
                    ),
                    100,
                )
                for tenant in WEIGHTS
            ]
            lines.append("| " + " | ".join([condition, policy, *values]) + " |")
    if plan_version == 2:
        lines += [
            "",
            "## Completion-conditioned pooled latency",
            "",
            "| Condition | Policy | Samples | First text p50 / p95 / p99 (ms) | E2E p50 / p95 / p99 (ms) |",
            "| --- | --- | ---: | --- | --- |",
        ]
        for condition, group in result.items():
            for policy, pooled in group["pooled_metrics"].items():
                values = [
                    " / ".join(
                        fmt(pooled[key][level], 1000) for level in ("p50", "p95", "p99")
                    )
                    for key in (
                        "pooled_first_text_seconds",
                        "pooled_end_to_end_seconds",
                    )
                ]
                lines.append(
                    f"| {condition} | {policy} | {pooled['completion_latency_samples']} | {' | '.join(values)} |"
                )
        if manifest.get("scheduling_diagnostics_version") == 2:
            lines += [
                "",
                "## Gateway fairness during contention",
                "",
                "This proxy counts estimated work reserved when both tenants have queued requests, including the selected ticket. It uses prompt tokens plus the output cap and divides each tenant's work by its weight.",
                "",
                "| Condition | Policy | Contended reservations | Weighted Jain index |",
                "| --- | --- | ---: | ---: |",
            ]
            for condition, group in result.items():
                for policy, pooled in group["pooled_metrics"].items():
                    fairness = pooled["contended_dispatch_fairness"]
                    if fairness is None:
                        lines.append(f"| {condition} | {policy} | n/a | n/a |")
                    else:
                        lines.append(
                            f"| {condition} | {policy} | {fairness['reservations']} | {fmt(fairness['weighted_jain'])} |"
                        )
    lines += [
        "",
        "## Paired goodput differences",
        "",
        f"Positive differences favor {reference}. Units are SLO-compliant requests per second.",
        "",
        "| Condition | Baseline | Mean | Median | 95% paired bootstrap interval |",
        "| --- | --- | ---: | ---: | --- |",
    ]
    for condition, group in result.items():
        for baseline, change in group[comparison_key].items():
            interval = change["paired_bootstrap_95"]
            limits = (
                f"[{fmt(interval[0])}, {fmt(interval[1])}]"
                if interval is not None
                else "n/a"
            )
            lines.append(
                f"| {condition} | {baseline} | {fmt(change['mean_goodput_difference'])} | {fmt(change['median_goodput_difference'])} | {limits} |"
            )
    lines += [
        "",
        "## Outcome accounting",
        "",
        "Counts sum all trials in each condition. Launch lag is the largest trial-level P95 in the group.",
        "",
        "| Condition | Policy | Offered | Completed | Rejected | Expired | Failed | Unfinished | Max launch lag P95 (ms) |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for condition, group in result.items():
        for policy, summaries in group["policy_runs"].items():
            outcomes: Counter[str] = Counter()
            for row in summaries:
                outcomes.update(row["outcomes"])
            fields = [sum(row["offered"] for row in summaries)]
            fields += [
                outcomes[state]
                for state in ("completed", "rejected", "expired", "failed")
            ]
            fields.append(outcomes["incomplete"] + outcomes["cancelled"])
            lag = fmt(max(row["launch_lag_p95_seconds"] for row in summaries), 1000)
            lines.append(
                "| " + " | ".join([condition, policy, *map(str, fields), lag]) + " |"
            )
    if any(event.scheduling is not None for trial in trials for event in trial.events):
        lines += [
            "",
            "## First reservation diagnostics",
            "",
            "A negative margin means the predicted service exceeded the deadline budget at reservation.",
            "A viable alternative had a nonnegative predicted margin and an available compatible slot in the same tenant's queue.",
            "The counts describe decisions under the frozen predictor. They do not establish what an alternative would have achieved.",
            "",
            "| Condition | Policy | Observed offers | Queued | Reserved | Known margin | Negative margin | With viable alternative | Also missed SLO |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for condition, group in result.items():
            for policy, summaries in group["policy_runs"].items():
                counts: Counter[str] = Counter()
                for row in summaries:
                    counts.update(row.get("scheduling", {}))
                fields = [
                    counts[key]
                    for key in (
                        "observed",
                        "queued",
                        "reserved",
                        "known_margin",
                        "negative_margin",
                        "negative_with_viable_alternative",
                        "negative_with_viable_alternative_and_slo_miss",
                    )
                ]
                lines.append(
                    "| " + " | ".join([condition, policy, *map(str, fields)]) + " |"
                )
    lines += [
        "",
        "The primary evidence is `manifest.json` and the JSONL trial archive. `summary.json` includes every paired delta and per-trial outcomes.",
        "",
    ]
    (directory / "report.md").write_text("\n".join(lines), encoding="utf-8")
