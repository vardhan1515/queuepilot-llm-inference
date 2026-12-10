# Implementation roadmap

## v0.4.0 deadline-aware scheduling and long-lived release

Start from `daa3190df9265c0ed420fe992f7eeb00111a42a9`. The burst results show more SlackFair completions and lower point-estimate SLO goodput than FIFO. The paired interval crosses zero. Test the hypothesis that SlackFair sometimes dispatches predicted-late work ahead of a same-tenant request that still has a chance to meet its deadline. [v0.3 CPU evidence](../benchmarks/cpu-reference/README.md)

Keep the release focused on gateway admission and dispatch, using two pinned CPU workers for the primary evidence. Preserve the existing API, defaults, installed demo, and v0.3 benchmark artifacts. Defer GPU experiments, distributed infrastructure, and UI redesign.

### 1. Measure the existing scheduler

- [x] Confirm the base SHA, run the baseline Python suite, and regenerate v0.3 reports from the archived trials. Baseline evidence was 65 passing tests, one skip, and matching report and summary contents.
- [x] Capture enqueue and first reservation observations for the CPU experiment. Join them to the existing per-offer client timeline, terminal outcome, and worker measurements. Capture the best known dispatchable same-tenant alternative's margin before reserving a slot.
- [x] Use a fixed clock to show that SlackFair can select a negative-margin request while another eligible request from the same tenant has positive margin. Cover cancelled and expired queued work, which must have no reservation observation.
- [x] Run the two-seed pilot against real CPU workers and regenerate its report offline. See the [pilot evidence](execution-record.md#v040-scheduling-diagnostics-pilot).
- [x] Re-run the archived study plan with pinned CPU assets, identical arrivals across policies, and early feasibility rejection disabled. Verify one outcome per offer and matching trace hashes, warmup, and launch-lag checks. Compare negative-margin dispatches, likely bypasses, and their observed SLO outcomes. [72-trial regression](../benchmarks/cpu-regression/README.md)

The existing commands cover a two-seed pilot, the full regression replay, and report regeneration. Set the asset paths to the verified local files and give each run a fresh output directory. See the [pinned asset checks](cpu-model.md) before running inference.

```powershell
$server = 'C:/path/to/llama-server.exe'
$model = 'C:/path/to/qwen2.5-0.5b-instruct-q4_k_m.gguf'
uv run --locked queuepilot cpu-bench --server $server --model $model --plan benchmarks/cpu-reference/study-plan.json --pilot --output benchmarks/runs/v040-regression-pilot
uv run --locked queuepilot cpu-bench --server $server --model $model --plan benchmarks/cpu-reference/study-plan.json --output benchmarks/runs/v040-regression
uv run --locked queuepilot cpu-bench --report benchmarks/runs/v040-regression
```

### 2. Add baselines and DeadlineFair

- [x] Add EDF and global least slack with stable ties. Keep FIFO, WDRR, and SlackFair as comparisons.
- [x] Implement DeadlineFair within each tenant using feasibility tiers, calibrated service, and aging. Reuse WDRR for tenant selection. Calculate the prediction band in seconds from held-out absolute service residuals. Define behavior for unknown predictions and the exact tier boundaries.
- [x] Verify ordering, weights, aging versus hard expiry, cancellation, slot and admission refunds, and replay safety with a fixed clock and through the gateway. Run the existing recovery and Python checks. [Policy CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48475437006)

### 3. Pilot and freeze the primary study

- [x] Use the v0.3-shaped six-policy pilot to verify harness readiness. The confirmatory comparison will use fresh workload seeds and rates derived from a separate capacity pilot. [CPU pilot evidence](../benchmarks/cpu-deadline-pilot/README.md)
- [x] Build two deterministic synthetic profiles from pinned Azure token-size distributions. Record attribution and sampling, context clipping, and generated token lengths. Keep actual generated lengths separate from scheduler predictions. [Workload profiles and CPU smoke](../benchmarks/cpu-workloads/README.md)
- [ ] Pilot balanced traffic through underload, near capacity, saturation, and overload for both profiles. Exercise weighted and heavy-hitter demand in targeted saturation runs. Measure elapsed time and the paired goodput variance before fixing the matrix and test-seed count. Keep calibration, tuning, and test seeds disjoint.
- [ ] Freeze one primary saturated cell against WDRR. A proposed promotion rule is a point estimate of at least 5% relative goodput improvement, a paired 95% interval with a lower bound above zero, and each preregistered SLO, fairness, and aging guardrail met. Fix the exact cell, seed list, guardrail values, and treatment of missing samples in the versioned plan before inspecting primary outcomes.
- [ ] Define invalid timing and infrastructure failures before running the primary matrix. Rerun a complete paired block when a declared validity check fails, retaining the rejected raw block and failure reason. Count queue expiry, SLO misses, and ordinary backend failures as measured outcomes.
- [x] Hand-check outcome denominators, pooled latency, and seed-paired goodput data. Measure contention at reservation time and label the prompt-plus-output-cap service unit as a gateway proxy.
- [ ] Verify paired fairness and per-tenant SLO guardrail calculations against the final study matrix.

### 4. Run, reproduce, and ship

- [ ] Run the frozen real CPU matrix, reconcile all offers, and publish every planned cell, including adverse and inconclusive results. Confirm that rebuilding the summary and report from raw artifacts requires no workers.
- [ ] Publish plan, calibration, raw runs, environment, and checksums with the measured recommendation and study limits. Keep DeadlineFair experimental if it misses the frozen promotion rule.
- [ ] Require the existing Windows and Linux release checks, including package and installed-demo smoke checks, on the release candidate. Verify the released files and digests from the tag before entering maintenance.

Run the checks below after each code slice. Keep other CPU-heavy work idle during timed benchmark trials. For each checked item, record the command or artifact, observed result, and tested revision in the execution record. [Execution record](execution-record.md) · [CI checks](../.github/workflows/checks.yml)

```powershell
uv run --locked ruff format --check src tests
uv run --locked ruff check src tests
uv run --locked python -m mypy src
uv run --locked python -m pytest -q
uv run --locked python scripts/check_recovery.py
uv run --locked python scripts/check_docs.py
git diff --check
```

## v0.3.0 real-worker scheduling evaluation

The [CPU scheduling plan](cpu-scheduling-plan.md) specifies requirements, package and model licenses, implementation order, and the evidence needed for v0.3.0.

QueuePilot gives a small inference team a reproducible way to replay a workload across scheduling policies and measure tenant isolation, SLO goodput, and failure recovery. The primary path is a single gateway process with in-memory queues and three or more configurable local mock workers. A Linux GPU serving stack and paid cloud infrastructure are outside the required path.

## v0.2.0 release goal

From a fresh wheel install, a reviewer runs `queuepilot demo`, opens the printed localhost URL, streams a mock completion, and sees how the gateway queued, routed, and completed the request. The reviewer then compares FIFO and SlackFair on identical synthetic arrivals, observes a controlled worker failure, and exports a scenario that another installation can replay. This roadmap starts from the [published v0.1.0 release](release-notes.md). All v0.2.0 items below are planned.

### Scope and prerequisites

- **Required.** A foreground launcher with a packaged browser UI, a request inspector, a paired comparison with burst and steady presets, a controlled worker-failure walkthrough, and portable replay for those built-in simulation scenarios. Reuse the project's gateway, scheduler, mock worker, and simulator.
- **Supported demo environment.** Python 3.12 and a local browser on Windows and Linux. Node builds the separate React console and runs browser tests in CI. Users install the wheel and its Python dependencies once, then run the demo offline. Keep the mock path independent of a database, containers, GPU, model downloads, cloud accounts, and API subscriptions. [Requirements and license inventory](requirements.md)
- **Compatibility.** Preserve the existing bare CLI and flags, completion and SSE contracts, benchmark CLI, admin console, Compose, PostgreSQL migrations, and OpenTelemetry behavior. The demo uses a disposable configuration and mock workers on loopback. Its scenarios and inspector are available only in demo mode. Keep the v0.1.0 published evidence intact as the comparison baseline.
- **Follow-up releases.** Evaluate simulator calibration against the pinned CPU model after v0.2.0. Treat cross-host coordination, autoscaling, and GPU serving as separate projects with their own queue ownership, failure, and measurement requirements. [CPU-model baseline](cpu-model.md)

### Implementation and issue breakdown

The issue IDs below are planning references. QP-20 through QP-22 establish the launch path, trace contract, and comparison contract. QP-23 and QP-24 complete the reliability and replay workflows. QP-25 assembles their evidence for release. Work on the trace contract and deterministic fixtures can proceed after QP-20 while the full launcher is being finished.

| Issue | Depends on | Work item | Exit check |
| --- | --- | --- | --- |
| **QP-20 · Verify the launch and package design** | v0.1.0 baseline | Re-run the current entry points and record versions and results. Prototype a supervisor that owns real loopback HTTP sockets, brings up workers before the gateway, reports partial startup failures, and stops everything on Windows and Linux. Test packaging a placeholder asset into the wheel and building a wheel back from the source archive. Record the chosen supervision and asset-build approach. | Clean-venv smoke runs outside the checkout on both platforms. Demonstrate startup, port collision, failed worker startup, interrupt, and immediate restart. Confirm how both artifacts acquire assets and notices before committing to the UI build shape. |
| **QP-21 · Deliver a complete streamed request** | QP-20 | Add `queuepilot demo` without changing existing argument behavior. Bind the gateway and workers to loopback, use OS-assigned ports for disposable workers, print the actual URL when ready, and offer browser opening on request. Mount a dedicated `/demo` build from the package. Send a real streaming completion from the page and support cancellation. | Install the actual wheel without a source checkout. Verify readable startup and failure messages, a real SSE completion with one terminal marker, browser cancellation, and port cleanup. Run the original CLI, API, and console smoke checks. |
| **QP-22 · Explain scheduling and compare two policies** | QP-20 for contracts, QP-21 for UI | Collect typed decision events at existing admission, queue, reservation, retry, and terminal points. Keep a bounded in-memory history. Compare FIFO and SlackFair by feeding the same preset arrivals to the existing simulator and reusing its measurement output. Show per-tenant results, throughput, requests meeting the service-level objectives, and unsuccessful outcomes. | Inspect a queued, rejected, cancelled, and completed request at the real gateway. Hand-check comparison accounting on a small fixture, verify the input hash matches both sides, and run burst and steady presets. Show the prespecified trade-offs without requiring either policy to win. |
| **QP-23 · Demonstrate worker failure and recovery** | QP-21, QP-22 | Add demo-only presets using disposable workers and the existing replay contract. Show explicit unstarted overload with a healthy alternate, then a separate interruption after streamed content. Reuse the local recovery rehearsal to cover worker loss, draining, and return to service. Reset worker state between presets. | The eligible pre-execution failure records one retry and one successful outcome. The interrupted stream records one failed outcome with zero replays. Each case releases queue and worker capacity. Run another healthy completion immediately after reset. |
| **QP-24 · Export and replay a portable scenario** | QP-22 comparison contract | Define a versioned JSON schema for synthetic arrivals and immutable inputs, validate it before simulation, and reuse the existing simulator for both the browser comparison and a documented CLI replay. Support selecting an available policy for a counterfactual simulation. | Export from the browser and replay from a separate fresh installation. Compare canonical deterministic outcomes for the same inputs and version. Reject missing, oversized, corrupt, or unsupported files with an actionable message. Verify that replay cannot make network calls or write to paths supplied by the file. |
| **QP-25 · Rehearse and publish v0.2.0** | QP-21 through QP-24 | Update the README quickstart, prepare release notes and a short walkthrough, and add installed-wheel checks on Windows and Linux. Build the final wheel and source archive, package licenses and notices, record SHA-256 digests, rehearse rollback, and publish from the tested commit. | A fresh user completes the full reviewer flow using only the release asset. Existing checks pass on the exact release commit. Published assets match the verified local digests and the release links to its evidence. |

### Contracts and validation

#### Demo lifecycle and request inspection

- Use bounded startup and shutdown. Announce readiness only when the gateway and its expected workers are ready. Test interrupt during startup, interrupt with a stream in flight, an already-bound gateway port, and failure after partial startup. A standalone terminal should show logs and the URL. Starting the package should require only the original terminal.
- Scope the demo API to the loopback launcher. Validate the browser origin for state-changing requests and require a disposable local session for inspector reads and scenario actions. Test both direct cross-origin requests and route isolation in the normal gateway and container entry points. Keep injected failures in the demo session's own mock workers.
- Use an internally assigned correlation ID and relative elapsed timings. Store allowlisted metadata such as a worker alias, policy, reason code, attempt, and terminal outcome. Cap retention by count, age, and events per request. Test normal eviction and eviction under concurrency. Keep prompt text, generated text, authorization headers, and request IDs out of metric labels. Clear inspection history when the demo stops.
- Distinguish first non-empty streamed text, stream commitment, and completion. A role or keepalive frame does not count as text, and a missing stage is shown as unavailable. Show stable rejection and retry reasons taken from the actual gateway decisions. [Gateway lifecycle and retry contract](gateway.md)
- At QP-20, record the startup and shutdown timeouts and the runner used to select them. At QP-22, record the inspector and simulation limits with a boundary test for each. During the release rehearsal, time a first-time reviewer through streaming, inspection, and running a preset. Aim for a walkthrough under two minutes after installation and report the observed time.

#### Benchmarks and portable replay

- Pair FIFO and SlackFair on identical arrivals, seed, warm-up, measurement window, drain window, worker capacities, SLOs, and worker selection. Change queue policy alone in that comparison. Stamp each result with the workload hash and simulator version.
- Break the measured cohort into completed within SLO, completed outside SLO, rejected or expired, failed or cancelled, and unfinished where applicable. Verify that offered totals reconcile. Report goodput as SLO-compliant completions per second in the declared measurement window and the SLO success fraction against measured offers. Label completed-request P95 with its denominator and show rejection alongside it. Report tenant totals and unavailable percentiles explicitly.
- Ship two small presets with fixed inputs. Use the existing reference report to explain why bursts and steady traffic are both shown. The published 38.30 versus 28.00 goodput figures come from paired high-rate simulations and belong to that report's workload. Display newly computed values for the interactive presets. Use exact synthetic outcomes for correctness tests and the paired benchmark protocol for claims about performance. [Benchmark protocol](benchmarks.md) · [Reference workload evidence](../benchmarks/reference/README.md)
- Give scenario files a schema version, simulator version, trace digest, explicit arrival records, policy settings, workload and worker presets, measurement windows, and simulated fault schedule where applicable. Accept synthetic inputs and supported worker aliases. Apply server-side limits on bytes, request count, horizon, event count, and concurrent runs. Reject unknown schemas and invalid numbers before starting work. Omit arbitrary paths, URLs, credentials, prompts, and outputs.
- A saved file is an input to a simulation. Keep the live mock failure trace labeled separately from simulated workload results. Compare canonical outcome data for reproducibility, excluding run timestamps and host provenance. Record any simulator-version mismatch before replay so the user can tell when exact outcomes may differ.

### Risk and fallback register

| Risk | Signal | Response and verification |
| --- | --- | --- |
| Windows opens an extra terminal or leaves a worker behind | Installed-wheel smoke shows a new terminal, a stuck interrupt, or a port still bound | Keep the launcher in the invoking terminal. Change the supervision approach at QP-20 if needed. Check partial startup cleanup, interrupt, and immediate restart on both OSes. |
| Assets work from source only | Fresh install returns a blank demo page, missing assets, or missing license text | Fix build input paths and artifact inclusion. Build a wheel from the source archive, inspect both artifacts, and repeat the demo outside the checkout with external networking disabled after install. [Hatch build configuration](https://hatch.pypa.io/latest/config/build/) |
| An early and a late failure look the same | Retry counts disagree with the inspector, or output is duplicated | Tie the fixture to the actual retry boundary and exercise real HTTP streaming. Check emitted text, terminal outcome, attempts, and released capacity. Hold release for any replay regression. |
| Demo endpoints or trace data become visible in a normal deployment | A standard app serves a demo route, or an export contains request content or secrets | Keep demo registration under the dedicated launcher, allowlist stored fields, and exercise isolation and redaction tests. Treat exposure as a release blocker. |
| The simulation blocks the demo or accepts unreasonable replay workloads | An import or repeated click stalls inference or grows memory | Enforce input and concurrency bounds before scheduling, run comparisons outside the inference request loop, and test repeated runs while streaming. Reject oversized workloads with a clear in-page error. |
| Benchmark results look better because work disappears | Offered counts differ, completed-only P95 improves while rejection climbs, or the neutral workload is omitted | Reconcile outcome counts, use the same trace hash on both sides, show load and rejection prominently, and include the steady preset alongside the burst. |
| Free tooling, dependency terms, or a hosted check changes | An audit fails, a bundled notice is missing, or a runner or dependency becomes paid or unavailable | Recheck the exact locked artifacts and distribution terms. Use the existing local checks to diagnose hosted outages and resume publication after the release gate has evidence. Keep standard public runners and a free local workflow. [GitHub Actions billing](https://docs.github.com/en/actions/concepts/billing-and-usage) · [License inventory](requirements.md) |
| A verified change breaks a supported v0.1.0 workflow | The existing CLI, Compose, admin, migration, or HTTP contract checks fail | Fix or revert the breaking change on the working branch before release. Rehearse installing the v0.1.0 wheel in a fresh environment. If a defect escapes, document the workaround and publish a checked patch under a new tag. |

### Release gates and evidence

1. **Baseline.** Record the starting SHA and run the existing [CI checks](../.github/workflows/checks.yml) relevant to each change. Capture known failures with their environment and effect before modifying the related path.
2. **Milestone merges.** Use small owner-attributed commits with the issue ID, verification commands, and observed outcomes. Add acceptance tests for new behavior through the package CLI, real HTTP, and browser as appropriate. Run the affected checks before pushing a milestone and link its GitHub check or local evidence in the [execution record](execution-record.md). Each row is complete only when its exit check has evidence.
3. **Release candidate.** On the candidate SHA, complete format, lint, type, unit and localhost integration checks, dependency and secret scans, recovery and benchmark smoke, PostgreSQL, browser, and Compose checks. Include a browser walkthrough of keyboard use, streaming, inspection, the paired comparison, and export/replay. Check the final wheel on Windows and Linux and exercise a clean build from the source archive. Each artifact contains the applicable Apache-2.0 license and shipped third-party notices.
4. **Publish.** Create the tag from the verified commit and attach the tested wheel, source archive, and checksum file. Verify remote digests and attribution, install from the public release page, and run the reviewer flow once more. Record artifact hashes, the tag SHA, CI links, and actual benchmark claims in the release notes. [GitHub release documentation](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases)
5. **After publication.** Triage reports by reproducible scenario, OS, and version. Route packaging, privacy, incorrect retry, and misleading accounting bugs to a patch. Consider model calibration after the mock demo and replay contracts are stable.

## v0.1.0 foundation

Use the original [execution plan](execution-plan.md) and [execution record](execution-record.md) for the v0.1.0 work order, checks, and evidence.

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
