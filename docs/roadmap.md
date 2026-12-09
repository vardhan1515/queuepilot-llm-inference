# Implementation roadmap

QueuePilot gives a small inference team a reproducible way to replay a workload across scheduling policies and measure tenant isolation, SLO goodput, and failure recovery. The primary path is a single gateway process with in-memory queues and three or more configurable local mock workers. A Linux GPU serving stack and paid cloud infrastructure are outside the required path.

Use the [execution plan](execution-plan.md) for work order and specific checks. Use the [execution record](execution-record.md) to resume work and confirm which checks have evidence.

| Milestone | Deliverable | Required checks |
| --- | --- | --- |
| 0. Project foundation | Repository, cost and license inventory, milestone plan, gateway contracts, and execution record | Verify public remote and owner-attributed commits, exclude the personal research input, validate documentation links, and track the license decision as a release dependency |
| 1. Gateway and mock backend | FastAPI app, request validation, `/health/live`, `/health/ready`, request IDs, one mock backend, and completion and SSE responses | Clean checkout installation on Windows and Linux, real localhost HTTP/SSE smoke test, malformed and oversized request handling, 100 concurrent mock streams, and bounded shutdown |
| 2. Worker routing | Compatibility registry, bounded per-worker reservations, FIFO with a fixed worker order, round robin, least inflight, and least estimated work | Stable tie-breaking, worker saturation and compatibility checks, no overbooking under concurrent requests, and capacity released after every terminal outcome |
| 3. Tenant fairness and admission | API-key-derived tenant identity, tenant quotas, token budgets, weighted deficit round robin, and SlackFair with a simple EWMA predictor | Property tests for bounds and accounting, token-weighted fairness under sustained contention, no starvation under declared assumptions, conservative cold-start and stale-predictor behavior, and explicit overload responses |
| 4. Reliability | Queue expiry, downstream cancellation, bounded retry, worker health, draining, circuit breaker, and fault-injection backend | Inject timeouts, 429/5xx, dropped sockets, malformed chunks, worker loss, and shutdown races. Verify one terminal outcome, no post-stream replay, no resource leaks, and bounded recovery |
| 5. Observability and persistence | Prometheus metrics, OpenTelemetry tracing, PostgreSQL experiment metadata, and migrations | Reconstruct sampled request lifecycles, verify low-cardinality labels and redaction, rehearse migrations, and verify inference behavior during exporter and metadata database outages |
| 6. Benchmarks and experiment tooling | Deterministic simulator, live HTTP replay, comparison CLI, result exports, and benchmark report | Same seed/config produces the same simulation event order. Validate metrics against hand-calculated fixtures and compare policies on paired repeat runs with raw data and uncertainty intervals |
| 7. Local-model validation and console | OpenAI-compatible backend adapter tested with a small CPU model, minimal React experiment console, and a thin Python client | Pin model revision and checksum, run the same client contract against mock and real adapters, test `[DONE]`, disconnect and failure behavior, and verify keyboard navigation and export correctness |
| 8. Release | Two-tenant demo, container quickstart, public architecture and threat model, tagged release, technical write-up, and demo recording | Rehearse from a fresh clone, verify release notices and assets, run the full check suite, and link each published claim to its report and commit SHA. Track the upstream contribution attempt separately and recheck its target before contacting maintainers |

## Scheduling experiments

Keep queue ordering and worker selection independently configurable. Compare FIFO with a fixed eligible-worker order, FIFO with round robin, FIFO with least inflight, FIFO with least estimated work, weighted deficit round robin, and SlackFair. Keep worker selection fixed where the comparison is about queue ordering. Use an effectively unbounded queue only inside a capped simulator experiment to establish an overload baseline.

Cover steady traffic, mixed interactive and batch traffic, bursts, noisy tenants, uneven worker capacity, and degraded or disappearing workers. Send the same open-loop arrivals to each policy so slow policies still receive the same offered load. Capture seeds, hardware, code SHA, dependencies, warm-up, runtime, worker and model settings, offered traffic, and raw events. Run at least five paired independent repetitions for stochastic results and report 95% intervals across independent runs. Record TTFT, TPOT, end-to-end latency, queue wait, throughput, goodput, misses, rejections, tenant slowdown, weighted service fairness, and recovery time. Publish adverse and neutral outcomes alongside improvements.

## Commit and release workflow

1. Work in small changes that each leave the affected path verifiable. Describe the behavior, implementation decision, and check results with each milestone.
2. Run the applicable checks locally before pushing. Add GitHub Actions on standard public runners with read-only permissions and pinned actions. Introduce format, lint, type, unit, property, integration, dependency audit, secret scan, container build, and benchmark smoke checks when their corresponding code lands.
3. Use the repository owner's Git identity and verify the commit attribution and check results on GitHub after pushing. Push at verified milestones. Use normal fast-forward updates and add release tags after the clean-checkout rehearsal.
4. Keep generated traces, local credentials, downloaded model weights, and personal research notes outside Git history. Publish selected reproducibility manifests and reviewable result files with the release or report.
