# QueuePilot 0.1.0 release candidate

- CPU-first gateway with bounded admission, weighted deficit round robin, and SlackFair over a three-worker registry.
- Tenant and admin authentication, deadline and overload handling, disconnect cleanup, single safe replay, and worker draining and recovery.
- Prometheus metrics, OpenTelemetry traces, PostgreSQL experiment storage, a React console, and a typed Python client.
- Deterministic simulation, localhost replay, and a 500-run paired comparison with [raw evidence and findings](../benchmarks/reference/README.md).
- A [Compose quickstart](compose.md), [CPU-model check](cpu-model.md), and [technical write-up](technical-writeup.md).

## Console walkthrough

The browser test signed in with a disposable admin key, drained and resumed a mock worker, ran a synthetic experiment, and verified its JSON and CSV exports against the saved PostgreSQL run. [Watch the recorded walkthrough](media/queuepilot-console.webm) or [view the results screen](media/console-results.png).

## Upstream tutorial candidate

The [llama.cpp tutorial index](https://github.com/ggml-org/llama.cpp/issues/13523) is open and invites tutorials. A candidate submission is **Validate a CPU-only llama-server through an OpenAI-compatible gateway**. It would link the [QueuePilot walkthrough](cpu-model.md) and describe the pinned Windows build and model, readiness, both response modes, and cleanup after closing a stream. The draft is local and awaits authorization before posting to the upstream project.

## Release publication

The source license decision controls the GitHub `v0.1.0` tag and release. The expected release assets are the wheel and source archive, their SHA-256 hashes, and a link to the benchmark evidence. The project can be exercised from the public repository while the release decision is pending.
