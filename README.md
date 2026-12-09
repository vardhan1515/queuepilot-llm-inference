# QueuePilot | LLM Inference Scheduling & Reliability Platform

QueuePilot is a CPU-first gateway and experiment lab for measuring how admission control, tenant fairness, deadlines, and worker failures affect LLM inference. The project starts with deterministic mock workers and adds a small local model for protocol validation.

**Status:** Single-worker localhost gateway. See the execution record for verified work and the next step.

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

This milestone accepts one text-only choice with `system`, `user`, or `assistant` roles. The mock returns deterministic text, disregards generation temperature, and uses word pieces to simulate token output. Tenant authentication and scheduler policies are planned for later milestones. Keep this demo on loopback and use synthetic prompts.

## Checks and design

Run `uv run --locked python -m pytest` for the localhost tests and `python scripts/check_docs.py` for documentation links. GitHub Actions checks application linting, types, tests and dependency advisories on Windows and Linux, and checks documentation, whitespace, and commit history on Linux.

Run `uv run --locked python -m pytest -q -k overlapping_streams` to reproduce the 100-stream localhost smoke check.

- [Implementation roadmap and verification gates](docs/roadmap.md)
- [Step-by-step execution plan](docs/execution-plan.md)
- [Execution record and evidence](docs/execution-record.md)
- [Requirements, operating cost, and license review](docs/requirements.md)
- [Gateway architecture and reliability contract](docs/gateway.md)
- [Benchmark protocol and result schema](docs/benchmarks.md)
