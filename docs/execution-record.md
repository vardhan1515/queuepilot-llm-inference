# Execution record

Use the [execution plan](execution-plan.md) for step IDs and exit criteria. Update this record after verified work or when a failure affects the next step.

| Milestone | State | Evidence or next dependency |
| --- | --- | --- |
| 0. Foundation | Verified | Public `main` and owner attribution verified for `12a31a6` and `1f7677e`. The [foundation CI run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48242909899) passed for `1f7677e`. The personal report is ignored locally. |
| 1. Gateway and mock worker | Verified | Steps 1.1–1.4 complete. The [Windows and Linux CI run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48245760630) passed for `f1f11ba`. |
| 2. Worker eligibility and routing | Verified | Steps 2.1–2.3 complete at `a24912e`. The [Windows and Linux CI run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48247764482) passed. |
| 3. Fairness and admission | Verified | Steps 3.1–3.4 complete. [Windows and Linux CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48250165644) passed at `efee003`. |
| 4. Reliability | Verified | The [Windows and Linux CI retest](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48251665966) passed at `8200d10`. |
| 5. Observability and storage | Verified | [Windows, Linux, and PostgreSQL CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48252115760) passed at `37fa31e`. |
| 6. Simulation and benchmarks | Verified | [Application and PostgreSQL CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48253362210) passed at `b9623cd`. The [500-run sweep](../benchmarks/reference/README.md) matched a clean-clone reproduction. |
| 7. CPU model, client and console | Verified | The [application, PostgreSQL and browser checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48255421374) passed at `723f7f5`. The pinned CPU-model check passed locally. |
| 8. Rehearsal and release | Verified | The [release checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48259658672) passed at `bb77d9d`. [Apache-2.0 release v0.1.0](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.1.0) is public with three verified assets. |

## Checkpoint entries

For each verified slice, add one compact entry with these fields. Report failed or unrun work in the same format when it affects the next step.

| Field | Content |
| --- | --- |
| Step and status | Step ID, state, and specific behavior delivered |
| Revision and environment | Tested Git SHA or staged revision, OS, and relevant tool/backend versions |
| Checks | Exact command or CI job, input/fixture, observed outcome, and Pass/Fail/Not run |
| Evidence | Test output, GitHub run, run manifest, benchmark artifact, or short reproducible observation |
| Decision or blocker | Changed assumption, failed prerequisite, known limitation, or owner decision |
| Next step | First planned step with satisfied dependencies, or the retest required to proceed |

### 1.1 Packaging and application checks

- Verified at `53f46e6` on Windows CPython 3.12.10 and uv 0.13.7. `uv sync --locked`, the source/test Ruff checks, the liveness test and the hashed lock dependency audit passed locally. The host application-control policy blocked local mypy. The [Windows and Linux CI matrix](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48244629463) passed, including mypy and the audit.
- The [requirements review](requirements.md) records findings from the resolved environment.

### 1.2–1.3 Single-worker HTTP and SSE

- Verified at `550b4d1`. The Windows socket suite passed seven cases covering health and readiness, JSON and request IDs, malformed and oversized chunked bodies, and SSE success, split UTF-8/CRLF frames, malformed events, and a missing terminal event. Run `uv run --locked python -m pytest -q`. Ruff and the hashed dependency audit also passed locally, and the [Windows and Linux CI run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48245460529) passed.
- A Windows connection timeout on an absent worker exposed a `504`/`503` mapping issue in the initial test. Connection establishment now maps to worker unavailability (`503`) and the retest passed. Once connected, upstream response timeouts still map to `504` if response headers are pending.

### 1.4 Quickstart and concurrent streaming

- Verified at `f1f11ba`. The Windows CPython 3.12.10 rehearsal started both documented Python modules in separate processes and checked readiness, a JSON completion, and a stream with one `[DONE]` event.
- `uv run --locked python -m pytest -q` passed nine cases locally. The `-k overlapping_streams` case held 100 mock streams open before releasing them and checked isolated payloads, unique completion IDs, and one terminal marker per stream. The test harness checked that both servers shut down within five seconds without active connections or request tasks. A separate test confirmed upstream closure on a client disconnect.
- [GitHub CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48245760630) passed documentation, history scanning, and the lint, type, test, and dependency jobs on Windows and Linux. Next is 2.1.

### 2.1–2.3 Worker registry, baseline policies, and demo

- Verified at `a24912e` on Windows CPython 3.12.10 and uv 0.13.7. `uv run --locked python -m pytest -q` passed 28 cases locally. Ruff checks and the hashed dependency audit passed. The [GitHub run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48247764482) passed the Windows and Linux jobs and the documentation and history checks.
- `uv run --locked python -m pytest -q -k three_worker_assignments` replays the same five overlapping requests under all four policies. Worker-side counters observed configured peaks of 2, 2, and 1. The fixture verified the expected assignments, `429` when full, and zero outstanding slots and estimated work at teardown. Additional tests cover bounded FIFO order, expired and cancelled waiters, worker availability, context and model compatibility, socket cleanup, and rejection of worker redirects.
- The Windows CLI rehearsal launched three mock processes with the committed TOML configuration. Round robin assigned three short requests to `short`, `medium`, then `long`. An input above the two smaller context limits went to `long`. A second gateway invocation exposed its `least-estimated-work` override in the response header.
- The context and work estimates use whitespace-delimited words. Worker health uses polling. Full disconnect handling before response start is tracked in milestone 4. Next is step 3.1 for tenant identity and admission limits.

### 3.1–3.4 Tenant admission and fair scheduling

- `uv run --locked python -m pytest -q` passed 37 cases locally on Windows Python 3.12. The two-tenant socket test admitted exactly two requests and 20 estimated work units, shed background waiting work, denied spoofed tenant/SLO headers, verified admin separation and checked that no credential headers reached the worker. The final budget was zero.
- Deterministic fixtures verified weighted service on equal-cost and mixed-cost work, eventual dispatch for finite-cost jobs, idle deficit reset, fresh EWMA slack ordering, and stale/cold fallback. These checks establish scheduler behavior under fixtures. They precede the comparative benchmark.
- The initial [hosted run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48249488525) found a type narrowing error in the selection loop. A separate optional variable and Ruff formatting corrected it. Both hosted platforms passed in the [retest](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48250165644).

### 4.1–4.4 Reliability and failure rehearsal

- The local suite passed 46 cases, including queued socket disconnect, midstream cancellation, controlled-clock breaker transitions, one safe replay, and refusal to replay ambiguous backend failures. The process rehearsal drained a worker, killed it after first content, and verified no replay, alternate routing, restart, and zero final reservations.
- The [first Linux run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48250848584) showed that normal process termination drained an active stream instead of simulating abrupt loss. The rehearsal now forces an exit of its owned worker process and passed on both platforms at [`8200d10`](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48251665966).

### 5.1–5.3 Observability and PostgreSQL metadata

- Windows `uv run --locked python -m pytest -q` ran 48 passing tests and skipped the PostgreSQL round trip because this host has no configured PostgreSQL service. The local outage test verified inference continues with configuration loaded and a database-backed cold load fails gracefully.
- The [PostgreSQL CI job](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48252115760) passed the fresh V1 migration, concurrent V2 upgrade, admin-only snapshot and experiment round trips, idempotency and conflict checks, and persistence through a new gateway instance. The Windows and Linux app jobs passed in the same run.
- The localhost trace test reconciled offered requests, outcomes and attempts against Prometheus and reconstructed the receive-to-first-content lifecycle from OpenTelemetry. Synthetic credential and prompt sentinels were absent from traces, measurements, and structured logs. Asyncpg and versioned SQL handle storage and migration. Installed dependency metadata and the hashed audit passed.

### 6.1–6.4 Seeded benchmarks and reference evidence

- Windows `uv run --locked python -m pytest -q` ran 56 passing tests and skipped the database-specific test. Hosted checks passed the PostgreSQL service and both application jobs. The metric fixtures check arithmetic, rejection denominators, output timing, and finite drain. An HTTP replay fixture covers all offered requests on real localhost sockets.
- `uv run --locked python -m queuepilot.benchmark sweep` ran 500 simulations at `b9623cd`. An independent clone produced byte-identical report, archive, and summary files. [Reference findings](../benchmarks/reference/README.md) include a neutral workload and measured fairness and rejection trade-offs. These figures apply to the discrete-event mock only.

### 7.1–7.3 CPU adapter, client, and console

- The [pinned CPU smoke test](cpu-model.md) passed on the Windows host with llama.cpp build 13098, GPU layers set to zero, and the SHA-256-verified Qwen GGUF. It exercised JSON, SSE with terminal framing, early client close, subsequent inference, and `503` after stopping the model process.
- The production console build and `npm audit --prefix console --audit-level=moderate` passed locally. Playwright and disposable PostgreSQL 17.12 verified admin sign-in, drain and resume, keyboard entry to the builder, a persisted 12-request simulation, and JSON/CSV exports. The PostgreSQL test also passed on this host.

### 8.1–8.4 Release preparation

- The Windows wheel and source archives built successfully. A fresh environment installed the hashed runtime requirements and the wheel, then verified the CLI and packaged SQL migrations from outside the source tree.
- The initial [Compose run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48256000517) built the image, completed the two-tenant smoke and persisted raw events, and logged received traces in the collector. The last verification step depended on `rg`, which was absent on that runner. It now uses the runner's `grep`.
- The [retest at `0147a8d`](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48256463014) passed the clean checkout, wheel installation, pinned image build, three-worker Compose startup, tenant JSON and SSE requests, console, asset notices, metadata and JSONL persistence, Prometheus scrape, and collector trace assertions. Both application platforms and the PostgreSQL/browser job passed in the same run.
- The [release notes](release-notes.md) link the recorded browser walkthrough and a local tutorial contribution candidate for the open llama.cpp index.

- Release `v0.1.0` was published under `vardhan1515`. The tag matches the tested license commit, and GitHub's asset digests match the locally built wheel, source archive, and checksum file.

## v0.2.0 execution

Use [the current roadmap](roadmap.md#v020-release-goal) for scope, issue dependencies, and exit checks. For each issue, record the baseline, decision, command and result, and any work still needed. Run the smallest applicable real-entry-point check before committing. Link hosted evidence when available. A local pass applies to its tested environment. An unchecked item stays open until its check produces evidence. Release publication uses the artifact built from the exact verified commit.

### QP-20 and QP-21 launch and packaging

- Started at `356b106` with a clean tree and a successful [baseline CI run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48423356466). Windows Python 3.12 passed 56 tests with one database skip. The disposable-worker recovery script passed.
- The foreground gateway owns signal handling. Mock workers run in the same process and listen on pre-bound OS-assigned sockets. Launcher startup allows eight seconds for the mock workers. Each server allows three seconds for graceful request shutdown. The packaged demo uses repository-owned HTML, CSS, and JavaScript, with the separate React console continuing through its existing Node build. This removes a demo asset build step on both the wheel and source archive path.
- `uv build --no-sources` built a wheel from the source archive, including the demo assets and project license. The wheel was installed with locked runtime dependencies into a scratch Windows environment. `scripts/check_demo.py` verified the original CLI help, readiness, static assets, real SSE framing, occupied-port error, signal shutdown, and immediate reuse of the same port outside the checkout. The CI matrix repeats the installed check on Windows and Linux.
- [CI at `a30c024`](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48424566957) passed the installed demo and existing application checks on Windows and Linux, PostgreSQL with its console, Compose, and documentation and history scans. The synthetic worker startup failure test verifies that an error after partial startup releases the listeners.

### QP-22 through QP-24 inspection, reliability, and replay

- The demo inspector uses one local session, a 64-request history, a 120-second retention window, and a 24-event cap per request. It records internally generated correlation IDs and decision metadata through the existing gateway lifecycle. Ordinary gateway and container entry points have no demo routes. Browser checks exercised a streamed request, cancellation, queue rejections under a live burst, and the request timeline.
- The demo uses dedicated mock worker pairs for explicit unstarted overload and post-text interruption. The browser and socket checks verified successful retry to the healthy alternate with two attempts, a failed stream with one attempt after first text, and a healthy request following the failures. The pre-existing process rehearsal additionally covers abrupt process loss, drain, restart, and cleanup.
- The paired browser comparison uses the existing simulator with a fixed seed, trace, worker profile, and measurement windows. The CLI accepts a maximum 65,536-byte JSON file and 256 arrivals through a strict synthetic schema. The socket smoke exported both browser presets, replayed them through the CLI, and reconciled the per-policy offered counts. The comparison endpoint allows one simulation at a time off the HTTP loop.

### QP-25 release rehearsal

- The downloaded v0.1.0 wheel matched GitHub's published digest. It installed in a separate Windows environment and passed the existing CLI recovery smoke, including worker loss and restart.
- The [first v0.2.0 candidate](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48426079303) built locally from a clean checkout and passed the installed Windows smoke. Both hosted package jobs stopped during setup because their new Node setup action pin was mistyped. The corrected workflow uses the same pin as the existing console job.
- The [release run at `c25155a`](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48426414562) passed all seven jobs. It verified the installed wheel on Windows and Linux, the Linux browser walkthrough, PostgreSQL and the React console, Compose, dependency audits, and documentation and secret checks.
- Rebuilt the wheel from the source archive in a clean checkout of `c25155a`. Checked both packages for the three shipped demo assets and the Apache-2.0 license. The Windows socket rehearsal passed from the installed wheel. The installed Chromium walkthrough passed in about seven seconds in the automated fixture.
- Published [v0.2.0](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.2.0) as `vardhan1515` with the wheel, source archive, and checksum file. All three files downloaded through the public release verified against GitHub's SHA-256 digests and the original artifacts. A fresh Windows environment installed the public wheel and passed the localhost socket and Chromium walkthroughs, including streaming, queue rejection, worker failure behavior, scenario export and replay, interrupt, and restart. QP-20 through QP-25 are complete.

## v0.3.0 CPU scheduling evaluation

The [CPU scheduling plan](cpu-scheduling-plan.md) fixes the requirements, order of work, license inventory, and evidence gates. Its baseline is release `c25155a`, with work beginning on clean `0467f0b`.

### CPU-01 through CPU-03 prerequisites, implementation, and pilot

- The original pinned Windows llama.cpp archive and the Qwen GGUF matched both published SHA-256 values. The existing real CPU smoke passed JSON, SSE, interrupted client cleanup, subsequent workloads, and stopped-worker mapping. The baseline local suite passed 60 tests and skipped the PostgreSQL-only case. The development CPU was a Ryzen 7 5800H with eight physical cores, 16 logical processors, and 15.3 GiB of reported physical RAM.
- The pinned server produced identical rendered prompt counts and backend usage in a direct probe. The benchmark requests a terminal usage frame with backend prefill and decode timings and validates it on the live HTTP route. Focused tests exercised the admission toggle, calibrated queue ordering, terminal usage handling, and paired-trace validation.
- The first pilot fitted 24 training samples and evaluated a separate 12-sample holdout. The calibrated service predictor had 4.46% median absolute percentage error on that holdout, compared with 14.88% for the proportional word-count proxy. The pilot exposed that in-flight deadline timeouts could open a worker's circuit even when it was serving healthy late requests. For the comparative benchmark, queued SLO expiry remains enforced and in-flight requests can complete past their SLO under a separate backend timeout and the common drain cutoff. The normal gateway keeps its deadline behavior.

### CPU-04 primary trials

- The corrected pilot passed 12 matched trials with 216 real offers and zero worker failures. The primary run used a clean `bd2a3aa` checkout and the frozen calibration and plan, with 12 paired seeds, 18 offers per trial, three policies and two conditions. The raw archive contains all 72 trials and 1,296 offers. Totals reconcile to 1,108 completions, 167 queue expirations, 18 rejections, and three unfinished at the common drain cutoff. Backend usage matched the prepared prompt counts for all completed requests. The largest trial-level launch-lag P95 was 27.471 ms, below the 60 ms limit.
- The burst paired mean SlackFair goodput difference was −0.063 requests/s against FIFO (95% interval [−0.130, +0.005]) and −0.021 against weighted DRR ([−0.083, +0.036]). Both intervals included zero. SlackFair completed more burst requests than either baseline and had the highest weight-normalized cohort token fairness score. [Primary report and regeneration instructions](../benchmarks/cpu-reference/README.md)
- The initial [draft PR CI run](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48457250507) exposed a Windows-only constant to Linux mypy. Commit `4c94863` corrected the platform guard and kept the Windows execution flags identical to those used by the benchmark. The [retest](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48457584688) passed all seven hosted checks. The Markdown report and JSON summary regenerated byte for byte from the compressed raw archive.

### CPU-05 verification and public release

- The local suite passed 65 Python tests, with the PostgreSQL-specific test exercised by the passing hosted database job. The live recovery rehearsal passed. The installed v0.3.0 wheel passed a separate 12-trial CPU smoke from outside the repository and regenerated the primary report from the compressed archive. The wheel built from the merge commit matched the smoke-tested wheel byte for byte.
- [Pull request #1](https://github.com/vardhan1515/queuepilot-llm-inference/pull/1) merged as `e42096a`. Its [release CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48459348603) passed all seven jobs. A clean checkout of the merge commit built the source archive and wheel. Both include the project license. The separately licensed runtime and model files stay outside the release distributions. The Python and npm dependency sets are the same as those used by v0.2.0.
- Published [v0.3.0](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.3.0) as `vardhan1515`, with the wheel, source archive, evidence ZIP, and SHA-256 list. Public downloads of all four assets matched the verified build digests. The freshly installed public wheel passed the localhost demo and regenerated the published CPU report and summary byte for byte. CPU-01 through CPU-05 are complete.

## v0.4.0 scheduling diagnostics pilot

- Tested the diagnostics worktree based on `daa3190df9265c0ed420fe992f7eeb00111a42a9` on Windows with CPython 3.12.10, two single-slot llama.cpp build 13098 workers, and the pinned Qwen GGUF. The pilot manifest records `source_clean: false`. The [roadmap](roadmap.md#v040-deadline-aware-scheduling-and-long-lived-release) records the command, inputs, and remaining checks.
- Locked `python -m pytest -q` passed 68 tests with one PostgreSQL-only skip. Locked `python scripts/check_recovery.py` passed worker loss, failover, restart, and slot cleanup. Ruff format and lint, mypy, the tracked documentation check, and `git diff --check` passed.
- The locked `cpu-bench --plan benchmarks/cpu-reference/study-plan.json --pilot` run completed 12 matched trials and reconciled 216 offers to 199 completions and 17 queue expirations. Maximum trial launch-lag P95 was 18.496 ms against the 60 ms limit. The local artifacts are in `benchmarks/runs/v040-regression-pilot-20261209-230806`. The raw trial SHA-256 is `3b13f8c7afc7867d8741cb9f08f2ccc50b2bc61fa52176a12482d3fafd5caa16`. Locked `cpu-bench --report` regenerated the pilot report and summary byte for byte. The same report reader reproduced the archived v0.3 output in a temporary directory.
- Across 36 burst offers per policy, SlackFair reserved six predicted-late requests while a dispatchable same-tenant request had a nonnegative predicted margin. WDRR recorded four cases and FIFO one. The selected requests missed their SLO in every such case. The pilot established that the diagnostic could observe the behavior on a real backend. The SLO outcome of an alternative selection remains unknown.

## v0.4.0 frozen v0.3 regression

- Ran the roadmap's full CPU replay from clean commit `4e321a454e382f91ac80b09963d235608880231c`. All 72 prepared-trace hashes and the frozen plan matched the v0.3 archive. The run reconciled 1,296 offers to 1,094 completions, 174 queue expirations, 25 rejections, two unfinished offers, and one client protocol-or-transport failure before any scheduling observation. Peak trial launch-lag P95 was 25.368 ms, below the 60 ms limit.
- SlackFair dispatched 47 predicted-late burst requests with a dispatchable same-tenant alternative at nonnegative margin, compared with 32 under WDRR and 24 under FIFO. All identified requests missed their SLO. Both paired burst goodput intervals for SlackFair crossed zero. The replay measures how often the policy selected these requests. Measuring the impact of changing that ordering requires a controlled policy comparison.
- Regenerated the report and summary offline byte for byte. The compressed trial archive, frozen plan, runtime manifest, report, and checksums are available for review. [Regression evidence](../benchmarks/cpu-regression/README.md) · [Diagnostics CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48470474144)

## v0.4.0 scheduler and six-policy pilot

- The Windows test suite on the scheduler change passed 82 tests with one PostgreSQL-only skip. The recovery rehearsal and hosted PR checks passed. Tests covered global ranking across tenants, deterministic ties, DeadlineFair's tier boundaries, unknown predictions, aging, weighted rounds, expiry, cancellation, and end-to-end dispatch. [Policy CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48475437006)
- Ran the six-policy CPU pilot from clean commit `545d0138cd8b5534c5d8a33765b421d143e73c6e` using `cpu-bench --plan <pilot-plan> --pilot`. Verified all 24 trace hashes against the v0.3-style pilot inputs, reconciled 432 outcomes, and reproduced the generated report offline. The policy remains experimental pending the multi-load study. [Six-policy pilot](../benchmarks/cpu-deadline-pilot/README.md)
- The pooled reporting and contention observation change passed 85 Windows Python tests with one PostgreSQL-only skip, plus the recovery rehearsal, Ruff, mypy, and the documentation check. Hand-checked request-weighted latency and a 2:1 weighted-service fixture. CI also exercises regeneration of the v0.3 reference reports from the original archive.
- Replayed burst seed 700 with WDRR and DeadlineFair on two pinned CPU workers at commit `4ed9662` to check the new contention records. Both policies recorded five reservations during contention, and all 36 offers had scheduling observations. The smoke used one seed and verified instrumentation.
- Probed the public 2024 Azure Code and Conversation CSVs using eight evenly spaced 32 KiB HTTP byte ranges per file. Verified each response's byte range and retained the range digests locally in `benchmarks/runs/v040-azure-token-probe.json`. Before template overhead, 1,767 of 6,359 sampled Code rows and 3,198 of 6,298 sampled Conversation rows fit the current 1,024-token context. This probe motivates an explicit transformation and validation of synthetic workload sizes in the next pilot. [Azure dataset and attribution](https://github.com/Azure/AzurePublicDataset/blob/master/AzureLLMInferenceDataset2024.md)

## v0.4.0 Azure-shaped CPU workload qualification

- `scripts/sample_azure_workloads.py` reproduced all 6,359 Code and 6,298 Conversation token-count pairs from the pinned ranges. Verified the decompressed outputs against the checked-in samples. The manifest retains the public URLs, file sizes, upstream file digests, byte-range digests, and decompressed sample digests. [Workload source and commands](../benchmarks/cpu-workloads/README.md)
- `scripts/check_cpu_workloads.py` verified 18 seeded cases per profile against the pinned llama.cpp build 13098 and Qwen CPU model. All 36 prompt counts matched backend usage and all generated lengths stayed within their caps. In this sample, median prompt and generated lengths were 182 and 4 tokens for Code and 124 and 12 tokens for Conversation. The largest measured prompt-plus-cap budget was 544 tokens. This single-worker check qualifies the inputs for the capacity pilot. [Recorded usage](../benchmarks/cpu-workloads/workload-smoke.json)
- The separate seed 24101 capacity check measured 1.085 Code requests/s and 1.133 Conversation requests/s across two pinned workers after warmup. It produced candidate rates for the four gateway load regimes. Both lanes reconciled nine completions per worker for each profile. The open-loop runs and tenant mixes remain pending. [Capacity measurements](../benchmarks/cpu-workloads/workload-capacity.json)
- The locked Python suite passed 87 tests with one PostgreSQL-only skip. Ruff format and lint, mypy including both workload scripts, the tracked documentation check, and `git diff --check` passed.

## v0.4.0 paired gateway load and tenant-mix pilot

- Ran the documented `scripts/run_cpu_load_pilot.py` command from clean commit `58562266855dbf2b36a88c75ae109bede80c32e7`. Both workload profiles completed four balanced load levels plus weighted and heavy-hitter saturation. The run took about 13 minutes, reconciled 576 offered outcomes across 48 trials, and recorded no invalid pairs. Maximum trial launch-lag P95 was 23.196 ms.
- Independently checked all tenant assignments and scheduled arrivals against both pilot seeds. Verified report and summary regeneration from the compressed archive. DeadlineFair's goodput improved in some cells and fell in others. Only 14 reservations occurred during shared backlog, leaving the fairness comparisons sparse. The largest observed paired sample standard deviation was 0.170 requests/s. [Pilot evidence](../benchmarks/cpu-load-pilot/README.md) · [Runner CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48478376954)

## v0.4.0 frozen CPU evaluation

- Committed the study inputs and primary promotion thresholds before collecting the first trial. The study ran from clean commit `0f54f12b0f691bfeddf89425f4f3e006a8399ea7`. All 36 blocks and 96 policy trials passed launch validity. The maximum trial launch-lag P95 was 24.575 ms against the 60 ms limit. Reconciled all 1,152 offered outcomes and regenerated report and summary from the compressed blocks. [Frozen study and reproduction commands](../benchmarks/cpu-v040/README.md) · [Frozen runner CI](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48480909641)
- The primary 24-pair mean goodput difference was +0.027 SLO-compliant requests/s with a 95% interval of [−0.032, +0.081]. Unit checks cover promotion, missing matched fairness, and tenant SLO loss. The actual study had 22 paired fairness observations and met tenant, aging, and fairness guardrails. The interval failed the promotion rule, so v0.4 keeps DeadlineFair experimental.

## v0.4.0 publication and maintenance

- Verified 91 local Python tests with one PostgreSQL-only skip, Ruff, mypy, and the worker-loss recovery rehearsal. Built the release candidate's wheel from its source archive and passed the Windows installed-demo smoke. All seven hosted PR checks passed, including PostgreSQL and installed-demo checks on Windows and Linux. [PR checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48483652853)
- Merged [PR #2](https://github.com/vardhan1515/queuepilot-llm-inference/pull/2) as `vardhan1515`. All seven hosted checks passed on merge commit `1dad666f1753fb4ba2f9b0a998b1ccba88a1bc0c`. The wheel and source archive matched the checked candidate byte for byte and included the Apache-2.0 license and demo assets. [Merge checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48483912807)
- Published the [v0.4.0 release](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.4.0) as `vardhan1515`. Each of the four public downloads matched GitHub's SHA-256 digest and the verified local asset. Checked the public checksum file, installed the downloaded wheel in a fresh environment, passed the demo smoke, and regenerated both study outputs from the public evidence ZIP outside the checkout. The tag resolves to the verified merge commit. v0.4.0 now enters maintenance.
