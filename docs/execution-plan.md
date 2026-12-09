# QueuePilot execution plan

**Portfolio title:** QueuePilot | LLM Inference Scheduling & Reliability Platform

Build in milestone order. The required path runs on CPU with local workers, a local database and telemetry, and standard public GitHub runners. Follow the [gateway contract](gateway.md) for API and lifecycle behavior, the [benchmark protocol](benchmarks.md) for measurements, and the [requirements inventory](requirements.md) for cost and licensing. The [execution record](execution-record.md) holds progress and evidence.

## Resume and close out each step

1. Read the execution record and the contract for the active step. Check `git status --short --branch` and `git log -5 --oneline`. Inspect the current code, tests, and workflow before reusing a prior claim or command. Recheck GitHub when branch state or CI status matters.
2. Select the first unchecked step whose dependencies have passed. Identify the expected behavior and check before writing code. If a design decision changes the API, scheduler semantics, benchmark method, or a release criterion, update the relevant contract in the same change and record why.
3. Implement one verifiable change. Run applicable checks on the real entry point, including a representative failure case. Use synthetic data and local fixtures. A newly introduced tool needs a pinned version or artifact, platform compatibility, license and notice review, and a free way to run it.
4. Record the result with the exact commands, inputs or fixture, environment, and tested revision. Use `Planned`, `In progress`, `Verified`, or `Blocked` for work and `Pass`, `Fail`, or `Not run` for checks. A check that was skipped, timed out, or run on a different revision cannot close the gate. Record a failure with its expected and actual behavior and the remaining work.
5. Commit each independently verifiable change. Before pushing, inspect the staged paths and diff, run `git diff --cached --check`, and confirm the repo-local owner identity. Push normal fast-forward changes at completed checkpoints. Check the remote SHA, attribution to `vardhan1515`, and CI conclusion for that SHA. If CI fails, diagnose it, make a follow-up commit, and rerun the affected gates. If the evidence link becomes available after push, add it to the execution record in the next checkpoint and use the GitHub run directly in the interim.

### Checks by milestone

| First required | Checks to run from this milestone onward |
| --- | --- |
| 0 | `python scripts/check_docs.py`, Git whitespace checks, Gitleaks in CI, and GitHub attribution and status. |
| 1 | Locked install with `uv sync --locked`, `uv run --locked ruff format --check src tests`, `uv run --locked ruff check src tests`, `uv run --locked python -m mypy src`, and `uv run --locked python -m pytest`. Export the hashed lock requirements without the local project and audit them with `pip-audit`. Exercise localhost protocol tests on Windows and Linux. |
| 2–4 | Deterministic policy, property, concurrency, and fault tests. Put controllable clocks and failure fixtures in the test harness, and run socket-dependent cases against real processes. |
| 5 | PostgreSQL migrations, seeded metadata round trip, local telemetry checks, and service-outage integration tests. |
| 6 | Fixed-seed benchmark smoke run, schema and arithmetic fixtures, and independent reproduction of the published report. Keep long benchmark sweeps outside the per-push suite. |
| 7–8 | Locked console build and browser checks, CPU backend contract check, container build, clean-clone Compose demo, and release artifact verification. Keep the model download outside per-push CI. |

The commands for steps after foundation describe the intended check surface. As each first lands, put the exact runnable command in the repository or workflow and verify it before marking the check active.

## 0. Foundation

| Step | Work | Check and evidence |
| --- | --- | --- |
| 0.1 | Initialize the repository, configure `origin` and the owner identity, and exclude the personal report, credentials, models and generated runs. | Confirm `origin` points at `vardhan1515/queuepilot-llm-inference`, verify GitHub attribution, and inspect tracked files for excluded inputs. |
| 0.2 | Record the CPU-first toolchain and initial API, lifecycle, failure, threat, and measurement contracts. | Verify Markdown targets and scan the tracked diff. Track the project license as an owner decision before release. |
| 0.3 | Add CI for documentation and secret scanning. Create this plan and the evidence record. | Validate links and whitespace locally, confirm a clean checkout can run the docs check, and verify successful checks on the published SHA. |

## 1. Local gateway and mock worker

| Step | Work | Check and evidence |
| --- | --- | --- |
| 1.1 | Create `pyproject.toml`, `uv.lock`, `src/queuepilot/`, and a test layout. Add a gateway entry point, loopback defaults, and a Linux/Windows CI matrix. | Clean checkout installs with a locked environment on both platforms. Verify lint, formatting, types, tests, and audit commands. Record the resolved tool and dependency review. |
| 1.2 | Add one deterministic mock worker over HTTP and gateway health, request IDs, request validation, body limits, and error envelopes. | Make real localhost requests. Verify ready/unready transitions, correct `400`/`404`/`413` responses and request-ID correlation. Exercise malformed JSON and an over-limit chunked body. |
| 1.3 | Implement non-streaming and SSE forwarding over a managed async HTTP client. Parse the first event before committing headers. | Assert message payload and content type, correct framing across split reads, metadata before first content, `[DONE]` once on success, JSON before an early fault and SSE closure after a late fault. |
| 1.4 | Rehearse the gateway and mock worker from the documented startup commands. | Run 100 concurrent healthy mock streams with capacity configured for the fixture. Assert 100 terminal successes, correct response isolation, zero leaked requests/tasks after teardown, and shutdown inside a preconfigured timeout. Save the smoke command and result. |

## 2. Worker eligibility and routing

| Step | Work | Check and evidence |
| --- | --- | --- |
| 2.1 | Configure three heterogeneous mock workers. Validate worker URLs, identities, model/context compatibility, and concurrency capacity. Reserve and release worker slots in the scheduler. | Test unknown model versus unavailable compatible worker, a full worker when another can serve, incompatible context and model, and URL restrictions from the threat model. Under concurrent dispatch, prove from observed active counts that worker capacity is never exceeded. |
| 2.2 | Implement FIFO queue ordering with fixed worker order, round robin, least inflight, and least estimated work. Keep ordering and worker selection independently configurable. | Use hand-worked sequences to assert selection, deterministic ties, skipping unavailable workers, and assignment after worker availability changes. |
| 2.3 | Extend the local demo from one to three workers and expose effective policies in run/configuration metadata. | Replay one mixed-size workload on every baseline. Match the expected assignments in deterministic fixtures and verify all slots return to zero after success or failure. |

## 3. Tenant quotas, weighted fairness, and SlackFair

| Step | Work | Check and evidence |
| --- | --- | --- |
| 3.1 | Add hashed API keys, tenant and SLO authorization, and independent admin credentials. Apply tenant, global request, and estimated-token admission limits. | Verify `401`, `403`, explicit overload responses, valid `Retry-After` when available, spoofed headers, and limits at one below, exactly at, and one above each bound. Concurrent requests must preserve quota and token accounting. |
| 3.2 | Implement weighted deficit round robin using estimated token cost. Define how idle tenants, insufficient deficit, large jobs, and temporarily incompatible queue heads behave. | Use small hand-worked traces for unequal weights and mixed work sizes. Verify deterministic repeatability, no negative deficit/double debit, and progress for a finite-cost eligible job under sustained contention with positive tenant weights. Record the workload and fairness tolerance before evaluating it. |
| 3.3 | Implement per-worker/model service prediction with EWMA and queue slack ranking within the fairness policy. Add cold-start and stale-prediction fallback. | Check slack arithmetic, equal-slack ties, negative slack and queue expiry, stale estimates, and that policy changes preserve compatibility, slot and queue invariants. |
| 3.4 | Exercise explicit rejection, bounded deferral, and background shedding with a two-tenant workload. | Verify that a burst respects all hard bounds and that every accepted/rejected request reconciles with queue and slot totals. Capture the policy, limits, and observed response counts. Keep this a correctness check ahead of performance comparisons. |

## 4. Reliability and failure semantics

| Step | Work | Check and evidence |
| --- | --- | --- |
| 4.1 | Implement terminal-state cleanup, queue expiry, and disconnect propagation through the gateway and adapters. | Race disconnect, deadline, completion, and shutdown. Cancel while queued and during a real socket stream. Verify one terminal event, upstream close or explicit abandonment, and zero leftover reservations. |
| 4.2 | Implement at most one replay-safe retry on a different compatible worker within the original deadline. | Test a positively identified safe failure, backend overload, upstream `5xx`, timeout, connection drop, malformed SSE, and fault after headers or first content. Assert attempt count, response status/framing and cleanup against the [retry contract](gateway.md). |
| 4.3 | Add active/passive health, draining, circuit-breaker cooldown, and limited half-open probes. | Use a controlled clock for state changes. Shut down and restart a worker while requests are active. Verify draining preserves existing streams, open state blocks new dispatch, probes are bounded, and recovery follows the configured windows. |
| 4.4 | Run the failure matrix end to end on local processes. | Save a matrix of injection, client response, terminal state, attempt count, downstream cleanup, and recovery. Complete prior gates before starting a real model adapter. |

## 5. Metrics, traces, and experiment storage

| Step | Work | Check and evidence |
| --- | --- | --- |
| 5.1 | Add bounded Prometheus metrics, OpenTelemetry lifecycle spans, and structured logs. | Reconcile queue and outcome metrics with a known run. Check low-cardinality labels, trace correlation, and redaction with synthetic sentinels for credentials and payloads. Disable the exporter and confirm inference completes. |
| 5.2 | Define PostgreSQL metadata and migrations for tenants, workers, SLO profiles and experiment runs. Keep raw request events in JSONL. | Run a fresh migration and a supported upgrade, then test read/write round trips, duplicate-submit handling and restart behavior. Verify metadata failure with and without startup configuration already loaded. |
| 5.3 | Add admin-only worker, policy and experiment operations used by CLI and UI. Provide immutable run configurations and status. | Test admin authorization, invalid updates, idempotent submission, consistent running/completed/failed states, and paginated or bounded result export. |

## 6. Simulation, replay, and benchmarks

| Step | Work | Check and evidence |
| --- | --- | --- |
| 6.1 | Build seeded synthetic traces and a discrete-event simulator using the same policy logic. Cover interactive short/long, agent and batch workloads, steady and bursty load, step changes, skew, mixed workers, and a worker failure. | Same seed/configuration yields the same trace hash and event order. Test ordering of coincident events and zero-load/short-run edge cases. Place the unbounded comparison only in a capped simulator run. |
| 6.2 | Add open-loop localhost replay, manifest and event exports, summary calculation, and CLI operations for starting, comparing, and reporting runs. | Test request and outcome reconciliation, timing and metric arithmetic, queue/tenant units, percentiles, and failure classifications against fixtures. Verify missing TPOT remains unavailable and rejections stay in the attainment denominator. Add a quick benchmark smoke job. |
| 6.3 | Freeze workloads, load levels, SLOs, warm-up/drain rules, comparison pairings, and uncertainty method before the comparative sweep. Exercise every baseline, weighted fairness and SlackFair. | Retain commit SHA, trace hashes, seeds, backend versions, hardware, raw events, and commands. Run at least five paired independent repetitions for stochastic results and compute 95% intervals across independent runs. Repeat from a clean checkout. |
| 6.4 | Publish the benchmark report with plots/tables and limitations. | Every number traces to a committed manifest or versioned artifact and a reproduction command. Document adverse, neutral, and inconclusive results. Performance improvements count as findings only after measurement. |

Before 6.3, record how three hypotheses will be evaluated. Compare SlackFair with FIFO and least-work routing for SLO goodput and total completions under bursts. Compare weighted token accounting with request-count quotas for tenant slowdown and utilization. Compare bounded admission with the capped simulation baseline for tail latency, rejection rate, and recovery. Record minimum meaningful effect sizes and allowable trade-offs before collecting comparison results. Keep correctness criteria independent of whether a hypothesis holds.

## 7. CPU model, Python client, and experiment console

| Step | Work | Check and evidence |
| --- | --- | --- |
| 7.1 | Pin the llama.cpp release and the exact CPU model revision, file, checksum and terms. Implement the OpenAI-compatible adapter and validate on localhost. | Use the same gateway client contract with mock and model adapters. Verify non-streaming and streaming content, `[DONE]`, cancellation behavior and error mapping. Record environment and adapter behavior. Limit claims to protocol validation unless independently benchmarked. |
| 7.2 | Add a thin Python client and examples for completion, streaming, errors and cancellation. | Exercise the installed package against a running gateway. Verify client timeouts, response errors, request IDs and closure of interrupted streams. |
| 7.3 | Build the console for Overview, Workers, Experiment Builder and Experiment Results. Connect it to real run data and CSV/JSON exports. | Verify a locked install and production build. Run the experiment flow in a browser and check loading/empty/error states, keyboard navigation, visible focus, readable charts, status labels and the equality of exported and stored results. |

## 8. Rehearsal and release

| Step | Work | Check and evidence |
| --- | --- | --- |
| 8.1 | Ship a local Compose quickstart, container recipe, minimal examples, architecture and threat model. | Build from pinned inputs and rehearse from a clean clone. Start the gateway, three mock workers, database and telemetry. Run a two-tenant experiment and verify shutdown and local data cleanup. Verify dependency audits, image/base-layer notices and the free host-native path. |
| 8.2 | Produce the technical write-up, reproducible benchmark artifacts, short demo recording and release notes. | Check every feature against working code/tests and each performance claim against exact artifacts. Use the project title from this plan. Verify the documentation and demo match the release candidate. |
| 8.3 | Review project license with the owner, build the package/image, and tag the verified GitHub release after the decision. | Install and run the packaged artifact in a fresh environment and verify the tag SHA, CI results, release asset checksums and source/third-party notices. The owner decision can remain pending while implementation and release rehearsal proceed. |
| 8.4 | Identify a relevant upstream contribution opportunity and track it independently of the core release. | Recheck the open issue, maintainer guidance and current code. Save the candidate and evidence. Obtain explicit permission before posting or submitting externally. |

## When evidence conflicts with the plan

| Situation | Response |
| --- | --- |
| Local passes and CI fails | Compare OS, lockfiles, service versions and exact command. Keep the milestone open and reproduce the CI failure before closing it. |
| A timing test is flaky | Preserve the failure. Use controlled time for scheduler logic and a bounded real-socket run for integration. Record timing claims separately from invariant checks. |
| An assumption about an API, backend or license fails | Check the pinned source or artifact. Record observed behavior and the impact, then update the contract and checks with the implementation decision. |
| A benchmark is missing artifacts or has mismatched trace hashes | Treat the result as incomplete. Regenerate under the frozen configuration before drawing a conclusion. |
| SlackFair underperforms | Record the result, inspect the trade-off, and treat any revised policy as a new experiment with a new manifest. |
| A service, CPU model, or license decision is unavailable | Record the exact prerequisite and the affected step. Continue independent work whose gates are satisfied. |

The project is ready for a release only after the required gateway, scheduling, reliability, observability, reproducibility, real-model, and clean-clone gates have evidence and the project license decision is recorded. Resume claims require their own supporting test or benchmark evidence.
