"""Validate sampled workloads using the pinned tokenizer and real CPU generation."""

import argparse
import asyncio
from dataclasses import asdict
from pathlib import Path

import httpx

from queuepilot.benchmark import write_json
from queuepilot.cpu_backend import direct_completion, verify, workers
from queuepilot.cpu_calibration import warm_workers
from queuepilot.cpu_workload import (
    ProfileName,
    TokenTarget,
    load_profile,
    sample_targets,
    synthetic_request,
)
from queuepilot.protocol import ChatRequest

PROFILES: tuple[ProfileName, ...] = ("code", "conversation")
LOAD_FRACTIONS = (0.60, 0.85, 1.00, 1.20)


async def measure(
    client: httpx.AsyncClient,
    endpoint: str,
    requests: list[tuple[TokenTarget, ChatRequest]],
) -> list[dict[str, int | float]]:
    measurements = []
    for target, body in requests:
        usage, timings = await direct_completion(client, endpoint, body)
        if (
            usage.prompt_tokens != target.prompt
            or not 0 < usage.completion_tokens <= target.output
        ):
            raise ValueError(f"Unexpected backend token counts for target {target}")
        measurements.append(
            {
                **asdict(target),
                "measured_prompt_tokens": usage.prompt_tokens,
                "generated_tokens": usage.completion_tokens,
                "service_seconds": timings.service_seconds,
            }
        )
    return measurements


async def run(args: argparse.Namespace) -> None:
    backend = verify(args.server.resolve(strict=True), args.model.resolve(strict=True))
    args.output.mkdir(parents=True)
    results: dict[str, object] = {}
    async with (
        workers(
            args.server.resolve(), args.model.resolve(), 4, args.output
        ) as endpoints,
        httpx.AsyncClient(trust_env=False, timeout=15) as client,
    ):
        for profile_index, profile in enumerate(PROFILES):
            targets = sample_targets(load_profile(args.source, profile), args.seed, 18)
            prepared = []
            for index, target in enumerate(targets):
                case = profile_index * len(targets) + index
                body = await synthetic_request(client, endpoints[0], target, case)
                prepared.append((target, body))
            if args.capacity:
                await warm_workers(client, endpoints)
                clock = asyncio.get_running_loop()
                start = clock.time()
                lanes = await asyncio.gather(
                    measure(client, endpoints[0], prepared[::2]),
                    measure(client, endpoints[1], prepared[1::2]),
                )
                elapsed = clock.time() - start
                rate = len(prepared) / elapsed
                results[profile] = {
                    "elapsed_seconds": elapsed,
                    "completions_per_second": rate,
                    "offered_rate_candidates": [
                        rate * fraction for fraction in LOAD_FRACTIONS
                    ],
                    "worker_measurements": lanes,
                }
                print(f"{profile}: {rate:.3f} req/s across two workers", flush=True)
            else:
                measurements = await measure(client, endpoints[0], prepared)
                results[profile] = measurements
                print(
                    f"{profile}: verified {len(measurements)} generated requests",
                    flush=True,
                )
    write_json(
        args.output
        / ("workload-capacity.json" if args.capacity else "workload-smoke.json"),
        {"backend": backend, "seed": args.seed, "profiles": results},
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("server", "model", "source", "output"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=24001)
    parser.add_argument(
        "--capacity",
        action="store_true",
        help="measure throughput with both workers busy",
    )
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
