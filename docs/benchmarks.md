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
