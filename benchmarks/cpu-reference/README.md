# QueuePilot v0.3.0 real CPU reference study

The reference compares FIFO, weighted deficit round robin, and SlackFair through QueuePilot's normal inference gateway and two local llama.cpp workers. The pinned model is Qwen2.5-0.5B-Instruct Q4_K_M. The [study report](report.md) describes the observed results. The [manifest](manifest.json) identifies the exact code, model, worker configuration, and host used to collect them.

The frozen conditions used 1.106 nominal offered requests/s for steady traffic and 2.036 for bursts. Each of 12 seeds supplied 18 arrivals to each policy in both conditions, for 72 trials and 1,296 offers. An independent set of 24 calibration samples and 12 holdout samples preceded the primary trials. The held-out median absolute percentage error was 4.46% for the calibrated service-time model and 14.88% for the proportional word-count proxy. [Calibration samples and errors](calibration.json)

Steady goodput was 1.091–1.096 SLO-compliant requests/s across the three policies. In the burst, FIFO averaged 0.661, weighted DRR 0.619, and SlackFair 0.598. SlackFair's paired difference versus FIFO was −0.063 requests/s with a 95% bootstrap interval of [−0.130, +0.005]. SlackFair completed 165 of 216 burst offers with a cohort token fairness score of 0.912. FIFO completed 139 of 216 with a score of 0.841. The paired evidence establishes the observed trade-off and leaves the direction of the goodput effect uncertain on this host. All 1,296 outcomes reconcile to 1,108 completions, 167 queue expirations, 18 rejections, and three unfinished at the drain cutoff. [Primary measurements](report.md)

The gateway applied the same bounded admission in every policy. Admission's policy-specific early feasibility check was disabled. Queued requests were subject to the same expiry rules, and dispatched requests could finish beyond their latency objective within the common drain. First-text latency is measured from actual client launch. Goodput is measured over the arrival window. The cohort token fairness score uses weight-normalized tokens from completed requests. The [protocol](../../docs/cpu-scheduling.md) explains the controls and limits.

## Reproduce

Regenerate the report and summary from the compressed JSONL with an installed QueuePilot wheel or the source checkout.

```console
python -m queuepilot cpu-bench --report benchmarks/cpu-reference
```

To repeat the exact study plan, use the documented [local downloads](../../docs/cpu-model.md) and a comparable CPU host. The `--plan` flag uses the stored calibration and workload settings. Timing and effects can vary on another host.

```console
python -m queuepilot cpu-bench --server path/to/llama-server.exe --model path/to/qwen2.5-0.5b-instruct-q4_k_m.gguf --plan benchmarks/cpu-reference/study-plan.json --output benchmarks/runs/cpu-reproduction
```
