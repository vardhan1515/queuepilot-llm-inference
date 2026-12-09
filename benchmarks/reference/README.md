# Reference benchmark findings

The reference contains 500 simulation runs covering ten policies, five workload types, two offered rates, and five paired seeds. The [report](report.md) gives the policy breakdown, [summary data](summary.json) contains per-run metrics, and the [compressed raw records](runs.jsonl.gz) preserve every offered request and its run manifest. The source is `b9623cd005e019fd2cbe683e064927bb9668e1b2`. Two clean executions on the same Windows Python 3.12.10 host produced identical SHA-256 hashes for all three artifacts.

- **H1, mixed-load goodput.** In the high-rate burst simulation, SlackFair averaged 38.30 SLO-compliant requests/s against 28.00 for FIFO. The paired difference was +10.30 requests/s with a 95% bootstrap interval of +6.90 to +14.46. Mean completions were 44.6 versus 40.0. At the lower steady rate, the goodput difference was zero.
- **H2, tenant interference.** At the high stepping rate, the weighted estimated-work policy increased tenant A's mean P95 slowdown from 1.028 to 1.063 relative to weighted request-count accounting. At the high burst rate it reduced slowdown from 1.312 to 1.277. These cases fall short of a consistent 10% reduction.
- **H3, overload controls.** In the high-rate burst simulation, bounded FIFO reduced mean completed-request P95 latency from 1.160 s to 0.329 s compared with the capped-unbounded run. Its average explicit rejection rate was 19.1% against zero in the comparison. The completed-request tail and the offered-request rejection rate describe different outcomes of the overload policy.

These results apply to the fixed mock service curves and offered traces. The simulator observes backend events directly. A separate localhost HTTP replay measures client-side behavior and does not contribute to the simulated effects above.

## Reproduce

From a fresh checkout of `b9623cd005e019fd2cbe683e064927bb9668e1b2`, install the locked Python environment and run the sweep.

```console
uv sync --locked
uv run --locked python -m queuepilot.benchmark sweep --output benchmarks/runs/reference-reproduction
```

| Artifact | SHA-256 on the reference host |
| --- | --- |
| `report.md` | `bb7170e8b746e92de8a262fd595101e90d269fe198d5047d9e75d2a41861380d` |
| `runs.jsonl.gz` | `429ff34f8d536638d940264fad6d7a34c75591c2076a6a84ca9380cf7cc7e0ad` |
| `summary.json` | `7256e581dfc6a3576f611d92e85df8463a5753949d9795c7dddba3ae4838e97b` |

Manifests include host and runtime details, so archive hashes can differ across environments. Compare trace hashes and event records for the same seeds when using another machine.
