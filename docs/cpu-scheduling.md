# Real CPU scheduling evaluation

QueuePilot runs the same inference gateway for FIFO, weighted deficit round robin, and SlackFair. This experiment drives two identical local llama.cpp workers over HTTP. It measures scheduling on a real CPU backend with fixed worker selection and admission settings. The packaged browser demo remains the fastest way to explore synthetic queueing and worker faults. [Demo walkthrough](demo.md)

The [reference CPU study](../benchmarks/cpu-reference/README.md) includes the measured results, frozen plan, calibration samples, and compressed raw records.

## Requirements and cost

Use Python 3.12 and the documented [llama.cpp b13098 and Qwen2.5-0.5B-Instruct Q4_K_M downloads](cpu-model.md). Verify their SHA-256 digests before extracting the executable and running the benchmark. The command verifies the model digest and the server build and records the executable digest in the run manifest. Benchmarking runs locally on CPU. The repository and Python distributions use [Apache-2.0](../LICENSE). The separate downloadable model uses Apache-2.0, and the pinned llama.cpp runtime uses MIT. Keep the publisher notices with any separately redistributed artifacts. [Dependency and license review](requirements.md)

## Pilot and primary run

From a locked source checkout, first run the pilot. With an installed wheel, use `python -m queuepilot` instead of `uv run --locked queuepilot`.

```console
uv run --locked queuepilot cpu-bench --server path/to/llama-server.exe --model path/to/qwen2.5-0.5b-instruct-q4_k_m.gguf --output benchmarks/runs/cpu-pilot
uv run --locked queuepilot cpu-bench --server path/to/llama-server.exe --model path/to/qwen2.5-0.5b-instruct-q4_k_m.gguf --plan benchmarks/runs/cpu-pilot/study-plan.json --output benchmarks/runs/cpu-primary
uv run --locked queuepilot cpu-bench --report benchmarks/runs/cpu-primary
```

Give each run a new output directory. The pilot records 24 training observations and 12 separate holdout observations across short interactive and longer batch requests. It applies the backend's chat template, tokenizes the rendered prompt, and verifies the result against the worker's usage. It fits simple nonnegative prefill and decode curves and learns per-class expected output counts. It reports held-out absolute percentage error alongside a word-based proportional proxy fitted on the same training split.

The pilot creates a frozen `study-plan.json` with calibration, SLOs, worker threads, rates, and study size. It also runs two exploratory paired seeds to check behavior and client timing. Use the same host and backend flags when using the frozen plan for primary trials. Use a fresh pilot to characterize a different machine. The primary seeds and prompts are generated independently of the calibration and pilot. `--trials`, `--requests`, and `--threads` set the generated primary plan at pilot time. Keep other heavy CPU jobs idle while measuring.

## Compare deadline policies on the regression workload

Copy a saved CPU study plan and set `schema_version` to `2`. Add a `deadline_fair` object with `deadline_fair_max_wait_seconds` and `deadline_fair_uncertainty_seconds`. Use the calibrated absolute residual P90 in seconds from the fit's `calibration.json` holdout error summary to set the uncertainty. Choose both values before running the comparison.

Pass the updated plan to `cpu-bench --plan` and add `--pilot` for a two-seed comparison. The harness rotates FIFO, weighted DRR, SlackFair, EDF, least slack, and DeadlineFair against the same prepared arrivals and common admission limits. This mode exercises the current steady and burst timelines ahead of the final multi-load study. Its report pools p50, p95, and p99 across completed requests and its JSON summary gives each outcome as a share of all offers. When the trace includes contention observations, the report also covers estimated work reserved while both tenants were queued. This is a gateway service proxy based on prompt tokens and requested output caps. An existing version 1 plan continues to run the three-policy regression, including its original rotation and report format.

## Controls and metrics

- The same explicit arrivals, synthetic prompt text, worker configuration, token accounting, weighted tenants, bounded budgets, and timing objectives are used across each policy group. Admission's optional SlackFair-specific feasibility filter is disabled. All policies expire queued requests under the same rules, and SlackFair uses the frozen service estimate to rank eligible work within each tenant. The CPU study uses a separate five-second backend timeout and allows already assigned requests to complete past their SLO within the fixed trial drain. A latency miss is therefore measured separately from a worker failure.
- Reservations use template-aware prompt tokens plus the output cap. Predicted service uses expected output and is used for slack ordering. All three policies share the same typed gateway, streaming path, and admission accounting. The benchmark requests usage-only SSE frames from the pinned backend, consumes those internally, and validates completed-request token counts and uncached timing. Ordinary inference keeps its existing streaming contract.
- Both workers have zero GPU layers and one slot each. The harness warms both before every trial, disables prompt cache reuse on measured requests, rotates the three-policy execution order, uses precomputed open-loop arrivals, and records scheduled versus actual launch timing. Trials stop at a common drain cutoff. A trial is rejected if p95 launch lag exceeds 60 ms.
- Goodput counts completions meeting both first-text and end-to-end objectives per second of the declared arrival window. The report shows completed-request P95s, offered-request rejection, per-tenant SLO attainment, and Jain's index over weight-normalized prompt and output tokens for completed requests. This cohort-based service metric does not infer time-varying backlog. A stream content chunk can contain more than one token, so the benchmark records first-text latency and exact backend token totals.
- Compare means and medians across paired seeds. Confidence intervals here are a paired bootstrap of goodput differences. Each `summary.json` also records the per-seed deltas, launch lag, outcome counts, output-token goodput, and service prediction errors. The test has one shared CPU host and one pinned model. Its measured rates describe this setup and its declared synthetic workload.

## Run files

| File | Contents |
| --- | --- |
| `calibration.json` | Pilot training and holdout samples with measured token counts and times, prediction errors, and estimated capacity |
| `study-plan.json` | Frozen rates, SLOs, sample size, thread count, and service model |
| `manifest.json` | Runtime, artifact digests, expected seeds, limits, warm-up, and the effective plan |
| `trials.jsonl` | One record per policy trial with the shared workload digest and every offered request's outcome |
| `summary.json`, `report.md` | Regenerable paired report and detailed per-trial summaries |
| `worker-1.log`, `worker-2.log` | Local diagnostics for your own run |

New runs also record optional experiment-only scheduling observations in each trial event. The enqueue snapshot estimates the time until a compatible worker slot becomes free from the active reservations with known service predictions. Other queued requests may receive those slots first. Requests sent directly to a worker have no enqueue snapshot. The first reservation records actual queue wait, its predicted finish margin, and the best known margin of a dispatchable request still queued for the same tenant. A queued request can expire without a reservation. Client timing, terminal outcomes, and measured backend service remain in the same per-offer record, with backend service available when the worker reports usage.

The regenerated report counts negative margins, cases with a nonnegative-margin alternative, and eventual SLO misses among those cases. The counts use the frozen predictor and describe observed choices. Predicting the outcome of an alternative would require a separate experiment. The archived v0.3 runs regenerate with their original output.

The [v0.2.0 reference sweep](../benchmarks/reference/README.md) is the separate deterministic mock study. Its throughput and goodput have their own workload, backend, and operating conditions.
