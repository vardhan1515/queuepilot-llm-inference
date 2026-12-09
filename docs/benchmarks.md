# Benchmark protocol

Use three execution modes. The simulator replays deterministic events and isolates scheduler decisions. Live localhost runs use the gateway, mock workers, and real sockets to exercise streaming and faults. A small local model validates the adapter contract. Label the mode and backend on every reported result.

## Run manifest and records

Each run manifest includes a schema version, run ID, code SHA, mode, hardware, runtime and backend versions, model identifier and revision, eligibility and worker capacity, policy and admission settings, workload name, trace hash, seed, warm-up and observation windows, and sample counts. Freeze that manifest at launch. Store timestamps as monotonic offsets from run start and identify wall-clock start separately.

Each request record includes experiment and request IDs, synthetic tenant and class, arrival, admission, dispatch, first content, final content and terminal offsets where observed, input/output token counts or estimates, worker and attempt IDs, terminal status and reason. Record token timing and injected failures as separate events. Use one terminal record per offered request, including requests rejected before admission or still outstanding when the drain window ends.

## Measurement rules

| Metric | Definition |
| --- | --- |
| Client-observed TTFT | First content received minus client request start. Exclude metadata-only chunks. |
| TPOT | Last content token time minus first token time, divided by output tokens minus one. Mark unavailable for fewer than two tokens or when the adapter cannot observe per-token timing. |
| Queue wait | First dispatch minus queue entry. Track retry queue wait separately. |
| End-to-end latency | Terminal completion minus client request start. State the outcome population used for percentiles. |
| Goodput | Requests meeting all objectives specified for their class divided by the measured arrival-window duration. Report by class and overall. |
| SLO attainment | SLO successes divided by offered requests in the measured arrival cohort. Report rejects, expiry, failures and incomplete drain separately so a smaller admitted population cannot inflate attainment. |
| Weighted service fairness | Jain's index over per-tenant delivered token work divided by weight for concurrently backlogged tenants. Publish allocation and backlog data with the index. |
| Tenant slowdown | Compare each tenant's shared latency distribution with an isolated run using the same traffic and hardware. |
| Recovery | Elapsed time from an injected fault to the first predeclared number of consecutive windows meeting the recovery threshold. Mark unavailable if recovery is unobserved. |

Predeclare latency objectives, load levels, exclusions, observation windows, and acceptance thresholds. Use paired seeds and identical arrivals across policies. Include warm-up traffic in the simulation or server state and exclude it from the measured arrival cohort. Use deterministic fixtures with known outcomes to validate accounting before timing runs. Report uncertainty across independent runs, and link the raw events, configuration and commands from the report. Negative and inconclusive findings are valid outcomes.

## Run and compare

The published [reference findings](../benchmarks/reference/README.md) cover the frozen paired sweep and link the raw records and reproduction command.

```console
uv run --locked python -m queuepilot.benchmark simulate --seed 11 --profile fifo --output benchmarks/runs/fifo
uv run --locked python -m queuepilot.benchmark simulate --seed 11 --profile slack-fair --output benchmarks/runs/slack-fair
uv run --locked python -m queuepilot.benchmark compare benchmarks/runs/fifo benchmarks/runs/slack-fair
uv run --locked python -m queuepilot.benchmark replay --port 8000 --seed 11 --output benchmarks/runs/live
uv run --locked python -m queuepilot.benchmark sweep --output benchmarks/runs/comparison
```

The simulator drives the same admission, queue, and worker selection code as the gateway with a virtual clock. Three configurable service curves turn estimated input work into prefill time and generated output units into inter-token timing. Equal-time completion events run before fault and timeout events, then arrivals run in trace order. The HTTP replay offers the trace on a precomputed schedule and records actual client start and content-arrival offsets. Its queue wait and weighted service fairness remain unavailable because the client cannot observe gateway queue state. Set both `QUEUEPILOT_BENCH_KEY_A` and `QUEUEPILOT_BENCH_KEY_B` for an authenticated replay, with matching profile authorization in the gateway config. Auth keys do not enter manifests or raw records. The replay expects the mock's one-unit-per-event framing.

`sweep` writes an archive containing each manifest and all offered outcomes, a machine-readable summary, and a Markdown report. The frozen reference uses 96 arrivals, seeds 11, 29, 47, 61, and 89, arrival rates 24 and 72 requests per second, a 0.25 s warm-up, and a maximum 1.25 s drain. The workload set covers steady, bursty, step, tenant skew, and worker loss. The simulated loss removes the first worker halfway through the offered trace for 0.25 s. Recovery is reported after two consecutive 250 ms windows with at least three arrivals and 70% attainment.

For H1, an improvement of one SLO-compliant request per second is the minimum useful effect, with a completion count tolerance of 5% relative to the baseline. For H2, compare the weighted estimated-work and request-count queues on the same worker policy. A 10% reduction in P95 tenant slowdown is a practical threshold and the completion count tolerance is 5%. For H3, compare bounded and capped-unbounded FIFO with per-request SLO enforcement disabled in both configurations. Evaluate a 10% reduction in P95 end-to-end latency against rejection rate, completions, and recovery. Recovery and fairness remain unavailable when the prerequisites for their measurement are absent. The capped-unbounded configuration runs only in simulation and its queue can never exceed the trace size.
