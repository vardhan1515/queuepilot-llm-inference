# Observability and experiment metadata

The gateway serves request, attempt, and outcome counters, request duration and queue wait histograms, and gauges for queue depth, admitted work and eligible workers at `/metrics`. Labels come from fixed terminal outcomes. Trace spans record receipt, queueing, dispatch, first content and the terminal outcome. The gateway emits one structured completion log with the trace ID, attempt count, time and outcome. Credentials, prompts, and generated text stay out of these observations.

Enable optional trace export with `--otlp-http-endpoint http://127.0.0.1:4318/v1/traces` and a local OTLP collector. The exporter batches spans in a bounded buffer. The gateway continues handling inference without a collector.

## PostgreSQL

Point `QUEUEPILOT_DATABASE_URL` at a dedicated PostgreSQL database. Set it in the process environment rather than the shell history or a tracked file. The migration role needs permission to create the metadata tables. CI uses a digest-pinned PostgreSQL 17 service. The gateway can run its mock and metrics paths without a database.

```console
uv run --locked python -m queuepilot.migrate
uv run --locked python -m queuepilot --config examples/two-tenants.local.toml
```

With the configured admin bearer key, use these operations under `/api/v1/admin`.

| Method and path | Purpose |
| --- | --- |
| `GET /status` | Read live admission totals and worker health and circuit state. |
| `PATCH /workers/{id}/drain` | Set `{"draining": true}` or `false` without interrupting the worker's current streams. |
| `PUT /configurations/{name}` | Save a named, immutable gateway configuration with its worker, tenant and SLO settings. |
| `GET /configurations/{name}` | Inspect persisted routing settings. The response omits credential configuration. |
| `PUT /experiments/{uuid}` | Create a queued experiment with a JSON `manifest`. Resubmitting the same manifest is idempotent. |
| `PATCH /experiments/{uuid}` | Move a run to `running`, `completed`, or `failed`. Supply a JSON `summary` when completing a run. |
| `GET /experiments/{uuid}` | Read the manifest, timestamps, status and summary. |
| `GET /experiments?limit=20&after={uuid}` | Page through runs by ID. Use the returned `next_after` to fetch the next page. |

Launch with `--stored-config NAME` to use a saved configuration on a new gateway process. A gateway that already loaded its configuration still serves inference during a PostgreSQL outage. Metadata calls return `503 metadata_unavailable` until the database returns. A cold start that requires a stored configuration exits if PostgreSQL cannot supply it. Keep raw per-request observations in local benchmark JSONL; only manifests, configuration snapshots and summaries belong in PostgreSQL.

Migrations use packaged SQL, checksums, and a transaction-scoped advisory lock. Run `uv run --locked python -m pytest -q -k postgres` with `QUEUEPILOT_TEST_DATABASE_URL` pointed at a disposable test database to reproduce the hosted migration and persistence checks. The PostgreSQL job upgrades a V1 database with an existing run, preserves that data, and validates concurrent requests and a gateway restart.
