# Local Compose quickstart

The Compose stack runs the gateway and React console, three mock workers, PostgreSQL, Prometheus, and a local OpenTelemetry Collector. Docker Engine with Compose is required. If using Docker Desktop, check its terms for your use. The host-native gateway, real CPU backend, and simulator also run without containers.

From a clean clone with Python 3.12 and uv, generate a private env file, build the pinned image, and start the services.

```console
uv run --locked python scripts/create_demo_env.py
docker compose --env-file .env.queuepilot build gateway
docker compose --env-file .env.queuepilot up --detach --no-build
uv run --locked python scripts/check_compose.py
```

| Local address | Purpose |
| --- | --- |
| `http://127.0.0.1:8080/console/` | Worker operations and experiment results. Sign in with `QUEUEPILOT_ADMIN_KEY` from the local env file. |
| `http://127.0.0.1:8080/v1/chat/completions` | Inference for `queuepilot-mock`. Use `QUEUEPILOT_INTERACTIVE_KEY` or `QUEUEPILOT_BATCH_KEY` as the bearer key. |
| `http://127.0.0.1:8080/metrics` | Gateway counters and histograms. |
| `http://127.0.0.1:9090/` | Prometheus UI. Query `queuepilot_requests_total` or `queuepilot_queue_depth`. |

From the console, open **Experiment Builder**, choose SlackFair and a bursty workload, and run the experiment. The gateway stores the manifest and summary in PostgreSQL. The result's raw JSONL stays on the `results` volume. View collector output with `docker compose --env-file .env.queuepilot logs collector`.

Stop the Compose stack with `docker compose --env-file .env.queuepilot down`. This retains the database and results volumes. Reuse the same private env file with those volumes. Host-facing ports bind to loopback. The mock workers share the gateway's container network namespace and expose only internal loopback endpoints.

## Package rehearsal

`uv lock --check` verifies the lockfile and `uv build --no-sources` builds the source distribution and wheel locally. CI creates an empty environment, installs the locked runtime dependencies and the wheel, verifies the gateway entry point and packaged migration SQL, and rehearses the Compose stack from a clean checkout. It removes only the disposable CI project's volumes at teardown.

The stack uses digest-pinned Python, Node.js, uv, PostgreSQL, Prometheus, and OpenTelemetry images. The gateway runtime keeps the bundled console notices at `/console/third-party-licenses.md`. Retain the notice files in the packaged distributions and the base images. See the [dependency inventory](requirements.md) and [project license decision](execution-record.md) before distributing release artifacts.
