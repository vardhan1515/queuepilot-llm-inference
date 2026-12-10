# QueuePilot release notes

## v0.4.0

- Added EDF, least slack, and experimental DeadlineFair. DeadlineFair retains weighted tenant scheduling and ranks queued requests by predicted deadline feasibility and urgency. [Gateway policy settings](gateway.md)
- Added request-level scheduling diagnostics, completion-conditioned pooled latency, and a contention fairness proxy. The archived v0.3 reports continue to regenerate from their original inputs. [CPU benchmark protocol](cpu-scheduling.md)
- Added reproducible Azure-shaped Code and Conversation workloads, a load and tenant-mix sweep, and a frozen CPU evaluation. [Workload profiles](../benchmarks/cpu-workloads/README.md) · [Load sweep](../benchmarks/cpu-load-pilot/README.md) · [Final study](../benchmarks/cpu-v040/README.md)
- Published 96 real CPU trials and 1,152 offered outcomes. In the primary condition, DeadlineFair's paired goodput difference versus WDRR was +0.027 requests/s with a 95% interval of [−0.032, +0.081]. DeadlineFair remains experimental. [Results and release criteria](../benchmarks/cpu-v040/README.md)

The [public v0.4.0 release](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.4.0) includes the wheel, source distribution, CPU evidence ZIP, and `SHA256SUMS.txt`. The tag points to `1dad666`. All seven [release checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48483912807) passed.

## v0.3.0

- Added `queuepilot cpu-bench` for paired real-worker comparisons of FIFO, weighted DRR, and SlackFair on a pinned llama.cpp and Qwen CPU setup.
- Added model-template token accounting, held-out service estimates, measured usage and timing collection, and an experimental admission control that isolates the scheduling policy comparison.
- Added frozen study plans, raw trial records, and offline report regeneration. [Setup and benchmark protocol](cpu-scheduling.md)
- Published 72 real CPU trials with 1,296 offered requests. SlackFair completed more burst work and had a higher cohort token fairness score than FIFO, while its paired mean SLO goodput difference was −0.063 requests/s with a 95% interval of [−0.130, +0.005]. [Findings and reproducible evidence](../benchmarks/cpu-reference/README.md)

The [public v0.3.0 release](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.3.0) includes the wheel, source archive, CPU evidence ZIP, and `SHA256SUMS.txt`. The tag points to `e42096a`. All seven [release checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48459348603) passed on that commit.

## v0.2.0

- Launch an installed localhost browser demo with `queuepilot demo`. The foreground process starts and stops the gateway and mock workers together.
- Inspect request queueing, dispatch, rejection, first text, retries, and terminal outcome. Rehearse a safe retry before execution and an interrupted stream after first text.
- Compare FIFO and SlackFair under the same burst or steady simulation. Export either scenario and replay the identical arrivals from the CLI.
- Follow the [demo walkthrough](demo.md) and the [execution record](execution-record.md#v020-execution) for verification evidence. The wheel and source archive include the project license and first-party demo assets.

The [public v0.2.0 release](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.2.0) includes the wheel, source archive, and `SHA256SUMS.txt`. The tag points to `c25155a`. All seven [release checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48426414562) passed on that commit.

## v0.1.0

- CPU-first gateway with bounded admission, weighted deficit round robin, and SlackFair over a three-worker registry.
- Tenant and admin authentication, deadline and overload handling, disconnect cleanup, single safe replay, and worker draining and recovery.
- Prometheus metrics, OpenTelemetry traces, PostgreSQL experiment storage, a React console, and a typed Python client.
- Deterministic simulation, localhost replay, and a 500-run paired comparison with [raw evidence and findings](../benchmarks/reference/README.md).
- A [Compose quickstart](compose.md), [CPU-model check](cpu-model.md), and [technical write-up](technical-writeup.md).

### Console walkthrough

The browser test signed in with a disposable admin key, drained and resumed a mock worker, ran a synthetic experiment, and verified its JSON and CSV exports against the saved PostgreSQL run. [Watch the recorded walkthrough](media/queuepilot-console.webm) or [view the results screen](media/console-results.png).

### Upstream tutorial candidate

The [llama.cpp tutorial index](https://github.com/ggml-org/llama.cpp/issues/13523) is open and invites tutorials. A candidate submission is **Validate a CPU-only llama-server through an OpenAI-compatible gateway**. It would link the [QueuePilot walkthrough](cpu-model.md) and describe the pinned Windows build and model, readiness, both response modes, and cleanup after closing a stream. The draft is local and awaits authorization before posting to the upstream project.

### Release publication

The [public GitHub release](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.1.0) includes the Apache-2.0 licensed wheel, source archive, and `SHA256SUMS.txt`. Tag `v0.1.0` points to `bb77d9d`. All [release checks](https://github.com/vardhan1515/queuepilot-llm-inference/actions/runs/48259658672) passed on that commit.
