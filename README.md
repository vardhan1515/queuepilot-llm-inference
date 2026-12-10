# QueuePilot | LLM Inference Scheduling & Reliability Platform

QueuePilot is a CPU-first gateway for measuring how admission control, tenant fairness, deadlines, and worker failures affect LLM inference. QueuePilot schedules gateway admission and dispatch. Its workers handle inference execution.

Download the latest [GitHub release](https://github.com/vardhan1515/queuepilot-llm-inference/releases/latest). QueuePilot uses the [Apache-2.0 license](LICENSE).

## Evaluate scheduling on real CPU workers

Use `queuepilot cpu-bench` to calibrate the pinned llama.cpp and Qwen backend and compare scheduling policies on matched open-loop trials. QueuePilot v0.4 adds earliest deadline first, least slack, and experimental DeadlineFair. The release study uses Azure-shaped synthetic request sizes and includes the frozen protocol and report regeneration commands. [CPU benchmark](docs/cpu-scheduling.md) · [v0.4 study](benchmarks/cpu-v040/README.md)

In the frozen v0.4 CPU study, DeadlineFair delivered 0.551 SLO-compliant requests/s versus WDRR's 0.524 in the primary condition. The paired 95% interval crossed zero, so DeadlineFair remains experimental. Use WDRR when weighted tenant scheduling is required. [Measured results and raw evidence](benchmarks/cpu-v040/README.md)

## Try the browser demo

Install the v0.4.0 wheel and run the demo from your terminal.

```console
python -m pip install queuepilot-0.4.0-py3-none-any.whl
python -m queuepilot demo
```

Open the printed local URL. Stream a request, inspect how it was scheduled, and compare FIFO with SlackFair on the same synthetic arrivals. Use the [demo walkthrough](docs/demo.md) to rehearse worker failures and replay a downloaded scenario.

## Run the mock gateway

From a clone with Python 3.12 and uv, install the locked environment.

```console
uv sync --locked
```

Start the worker and gateway in separate terminals.

```console
uv run --locked python -m queuepilot.mock_worker
uv run --locked python -m queuepilot
```

The gateway listens on `127.0.0.1:8000` and checks the worker on `127.0.0.1:8001`. In PowerShell, send a completion through the gateway.

```powershell
$qpRequest = @{
    model = 'queuepilot-mock'
    messages = @(@{role = 'user'; content = 'hello QueuePilot'})
    max_tokens = 8
    stream = $false
}
$qpRequest | ConvertTo-Json -Depth 4 | Invoke-RestMethod `
    -Uri 'http://127.0.0.1:8000/v1/chat/completions' -Method Post -ContentType 'application/json'
```

Set `stream` to `$true` to receive SSE events and a terminal `[DONE]`.

```powershell
$qpRequest.stream = $true
$qpRequest | ConvertTo-Json -Depth 4 -Compress | curl.exe --no-buffer `
    --header 'Content-Type: application/json' --data-binary '@-' `
    'http://127.0.0.1:8000/v1/chat/completions'
```

The gateway accepts one text-only choice with `system`, `user`, or `assistant` roles. The mock returns deterministic text, disregards generation temperature, and uses whitespace-delimited words to simulate token output. Keep this demo on loopback and use synthetic prompts.

## Compare routing with three mock workers

Stop the single-worker quickstart and run each worker command in its own terminal.

```console
uv run --locked python -m queuepilot.mock_worker --port 8001 --context-tokens 128 --chunk-delay-ms 15
uv run --locked python -m queuepilot.mock_worker --port 8002 --context-tokens 512 --chunk-delay-ms 30
uv run --locked python -m queuepilot.mock_worker --port 8003 --context-tokens 4096 --chunk-delay-ms 45
```

Start the gateway with the [three-worker configuration](examples/three-workers.toml).

```console
uv run --locked python -m queuepilot --config examples/three-workers.toml
```

Use `curl.exe --include` with the request above to see `X-QueuePilot-Worker` and `X-QueuePilot-Routing-Policy`. Round robin sends successive short requests to `short`, `medium`, and `long`. Restart with `--policy fixed`, `--policy least-inflight`, or `--policy least-estimated-work` to change worker selection. The queue remains FIFO. Run `uv run --locked python -m pytest -q -k three_worker_assignments` to replay the same overlapping mixed-size workload across all four policies and assert each worker's observed capacity.

## Checks and design

To exercise tenant admission, copy the [two-tenant template](examples/two-tenants.toml) to `examples/two-tenants.local.toml`. Generate three distinct keys and SHA-256 digests with the command below, once for each tenant and once for the admin. Put the digests in the local file and keep the raw keys for bearer authentication.

```console
uv run --locked python -c "import hashlib, secrets; key = secrets.token_urlsafe(32); print(key); print(hashlib.sha256(key.encode()).hexdigest())"
uv run --locked python -m queuepilot --config examples/two-tenants.local.toml
```

Start the default mock worker from the quickstart. Send `Authorization: Bearer <tenant-key>` on completion requests. The first authorized profile in the file is the default. `X-QueuePilot-SLO` selects another authorized profile. An admin key can read `GET /api/v1/admin/status` for current admission totals. `uv run --locked python -m pytest -q -k authenticated_burst` reproduces a two-tenant overload check with synthetic credentials.

Run `uv run --locked python -m pytest` for the localhost tests and `python scripts/check_docs.py` for documentation links. GitHub Actions checks application linting, types, tests and dependency advisories on Windows and Linux, and checks documentation, whitespace, and commit history on Linux.

Run `uv run --locked python -m pytest -q -k overlapping_streams` to reproduce the 100-stream localhost smoke check.

Run `uv run --locked python scripts/check_recovery.py` to rehearse drain, worker process loss, and recovery on localhost.

The gateway serves Prometheus metrics at `GET /metrics`. Pass `--otlp-http-endpoint http://127.0.0.1:4318/v1/traces` to export traces to a local collector. See the [observability and metadata guide](docs/metadata.md) for the optional PostgreSQL setup and admin API.

Run `uv run --locked python -m queuepilot.benchmark simulate --profile slack-fair --output benchmarks/runs/slack-fair` for a seeded policy experiment. The same CLI accepts `replay` against a running localhost mock gateway and `compare` for runs that share an arrival trace. [Benchmark protocol](docs/benchmarks.md)

- [Pinned CPU-model validation and Python client](docs/cpu-model.md)
- [React experiment console](docs/console.md)
- [Three-worker Compose quickstart](docs/compose.md)
- [Technical write-up and benchmark findings](docs/technical-writeup.md)
- [Release notes and recorded demo](docs/release-notes.md)

- [Implementation roadmap and verification gates](docs/roadmap.md)
- [Step-by-step execution plan](docs/execution-plan.md)
- [Execution record and evidence](docs/execution-record.md)
- [Requirements, operating cost, and license review](docs/requirements.md)
- [Gateway architecture and reliability contract](docs/gateway.md)
- [Benchmark protocol and result schema](docs/benchmarks.md)
