# QueuePilot | LLM Inference Scheduling & Reliability Platform

QueuePilot is a CPU-first gateway and experiment lab for measuring how admission control, tenant fairness, deadlines, and worker failures affect LLM inference. The project starts with deterministic mock workers and adds a small local model for protocol validation.

**Status:** Foundation. See the execution record for verified work and the next step.

Run `python scripts/check_docs.py` from a Git checkout to validate local documentation links. GitHub Actions also checks whitespace and scans commit history for secrets.

- [Implementation roadmap and verification gates](docs/roadmap.md)
- [Step-by-step execution plan](docs/execution-plan.md)
- [Execution record and evidence](docs/execution-record.md)
- [Requirements, operating cost, and license review](docs/requirements.md)
- [Gateway architecture and reliability contract](docs/gateway.md)
- [Benchmark protocol and result schema](docs/benchmarks.md)
