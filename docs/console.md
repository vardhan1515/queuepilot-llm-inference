# Experiment console

The React console is served by the gateway at `/console/`. It uses the same admin bearer key as the metadata API and retains it in memory until the page reloads. The Operations views show live worker and admission counters. The Experiment Builder runs a bounded synthetic experiment and stores the manifest and summary in PostgreSQL. The Results view exports the same saved run as JSON or a summary as CSV.

With Node.js 24, the locked Python environment, a migrated PostgreSQL database, and a configured admin key, build and serve the console.

```console
npm ci --prefix console
npm run build --prefix console
uv run --locked python -m queuepilot --config examples/two-tenants.local.toml --console-dir console/dist
```

Open `http://127.0.0.1:8000/console/`. Enter the admin key from the local configuration. Start an experiment from **Experiment Builder**. The server retains raw JSONL under `benchmarks/runs/<run-id>/` and stores only the manifest and summary in PostgreSQL. Change the local output directory with `--results-dir`. A browser refresh can recover completed runs from PostgreSQL. A gateway process loss during a run can leave its record in the running state for an admin to mark failed.

`npm test --prefix console` uses a disposable localhost worker and gateway. Set `QUEUEPILOT_TEST_DATABASE_URL` to a scratch database, build the console, and install Playwright Chromium with `npx --prefix console playwright install chromium`. The hosted PostgreSQL job runs the same browser flow through worker drain, simulation, and both downloads.
