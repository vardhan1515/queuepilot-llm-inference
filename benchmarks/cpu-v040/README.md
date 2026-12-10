# Frozen QueuePilot v0.4 CPU study

The primary run recorded **0.551 SLO-compliant requests/s for DeadlineFair and 0.524 for WDRR**. The difference was **+0.027 requests/s** with a paired 95% interval of **−0.032 to +0.081**. The 5.2% point estimate and the tenant, aging, and fairness checks met their thresholds. The goodput interval crossed zero, so DeadlineFair remains experimental and WDRR remains the reference for weighted tenant scheduling. [Generated report](report.md)

The run used clean commit `0f54f12b0f691bfeddf89425f4f3e006a8399ea7` on one Windows CPU host. All 96 trials accounted for 1,152 offers with 1,093 completions, 34 unfinished at drain, 24 queue expirations, and one failure. The maximum trial launch-lag P95 was 24.575 ms against the 60 ms limit. No blocks required retries. The fairness comparison had 22 matched contended seed pairs with 57 WDRR and 63 DeadlineFair contended reservations. Jain's index uses estimated work reserved during gateway contention. The CPU results apply to this model, machine, tenant count, and synthetic workload generator. [Run manifest](manifest.json) · [Raw blocks](blocks.jsonl.gz) · [Invalid block history](invalid.jsonl.gz) · [Summary](summary.json) · [SHA-256 checksums](checksums.txt)

## Frozen protocol

The primary comparison is DeadlineFair against WDRR on balanced Code traffic at 120% of the two-worker capacity estimate. This condition produced sustained contention in the exploratory sweep. Its selection is intended to measure queue ordering when both tenants compete for slots. Two secondary conditions check balanced Conversation at 120% and heavy-hitter Conversation at nominal capacity. The six-policy comparison uses the first six primary seeds with matched offers. The remaining seeds in the primary cell compare WDRR and DeadlineFair. [Frozen inputs](study-plan.json) · [Design pilot](../cpu-load-pilot/README.md)

The matrix has 24 primary seed pairs and six pairs in each secondary condition. Each policy receives 12 open-loop offers per trial. The training, uncertainty, pilot, and test seeds are disjoint. Admission, worker routing, timeout, drain, and SLO settings are shared within a pair. The pilot's largest paired goodput standard deviation was 0.170 requests/s. At that scale, 24 pairs target an approximate interval half-width of 0.068 requests/s. The study may leave a practical 5% effect unresolved, and it uses a fixed sample size.

## Promotion criteria

- DeadlineFair's primary point estimate improves mean WDRR goodput by at least 5%, and the two-sided paired 95% bootstrap interval for the absolute difference has a lower bound above zero.
- Each tenant's mean offered-denominator SLO share declines by at most five percentage points. The offered share of requests that expire while queued or wait more than one second before reservation increases by at most five percentage points.
- The mean paired difference in contention Jain index stays within 0.05 of WDRR in the adverse direction. A fairness pair exists when both policies record contended reservations on the same seed. Require eight such seed pairs and 20 contended reservations per policy overall. Missing or sparse contention fails this promotion check.

The primary comparison alone governs promotion. The secondary cells and six-policy subset describe other conditions. All offers contribute to the outcome denominator. Client-side censoring at the common drain is counted as unfinished. Queue expiration, worker failures returned to clients, and SLO misses remain valid outcomes.

## Invalid blocks and reproduction

A block contains all declared policies for a seed. P95 client launch lag above 60 ms or a runner-level OS or HTTP transport exception invalidates that attempt. Save the reason and any completed trials and rerun the entire block once. A launch-lag failure also preserves the rejected trial. If the retry is exhausted, stop without emitting a partial study report. A process interruption can resume from the last complete block using the same source revision, backend, host, and plan. The offline reporter requires every declared trial and checks matched trace digests, actual offers, and launch lag.

```powershell
uv run --locked python -m scripts.run_cpu_release_study --server $server --model $model --source benchmarks/cpu-workloads --study-plan benchmarks/cpu-v040/study-plan.json --output benchmarks/runs/v040-primary
uv run --locked python -m scripts.run_cpu_release_study --report benchmarks/runs/v040-primary
```
