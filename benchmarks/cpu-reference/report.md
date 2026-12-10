# QueuePilot real CPU scheduling evaluation

Primary on two identical local llama.cpp workers with 4 threads and one slot each.
12 paired seeds per condition. Each policy sees the same offered workload and admission limits.

Goodput counts requests meeting both the first-text and end-to-end objectives per second of the arrival window.
P95 values are averaged trial-level percentiles for completed requests. Rejections use all offered requests.
The token fairness index uses weight-normalized prompt and output tokens for completed requests across the entire offered cohort.

| Condition | Policy | Goodput (req/s) | SLO share (%) | Rejected (%) | First text P95 (ms) | Completed P95 (ms) | Token fairness | Tenant A within-SLO (%) | Tenant B within-SLO (%) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 1.096 | 99.074 | 0.000 | 826.996 | 1211.821 | 0.850 | 99.167 | 98.958 |
| steady | weighted-drr | 1.096 | 99.074 | 0.000 | 832.454 | 1213.654 | 0.850 | 98.125 | 100.000 |
| steady | slack-fair | 1.091 | 98.611 | 0.000 | 829.979 | 1205.375 | 0.850 | 98.125 | 98.958 |
| burst | fifo | 0.661 | 27.315 | 2.778 | 2953.983 | 3371.367 | 0.841 | 22.667 | 36.729 |
| burst | weighted-drr | 0.619 | 25.000 | 2.778 | 3122.979 | 3530.708 | 0.905 | 23.839 | 29.950 |
| burst | slack-fair | 0.598 | 25.000 | 2.778 | 3320.925 | 3740.825 | 0.912 | 24.480 | 27.173 |

## Paired goodput differences

Positive differences favor SlackFair. Units are SLO-compliant requests per second.

| Condition | Baseline | Mean | Median | 95% paired bootstrap interval |
| --- | --- | ---: | ---: | --- |
| steady | fifo | -0.005 | 0.000 | [-0.020, 0.010] |
| steady | weighted-drr | -0.005 | 0.000 | [-0.015, 0.000] |
| burst | fifo | -0.063 | -0.049 | [-0.130, 0.005] |
| burst | weighted-drr | -0.021 | 0.000 | [-0.083, 0.036] |

## Outcome accounting

Counts sum all trials in each condition. Launch lag is the largest trial-level P95 in the group.

| Condition | Policy | Offered | Completed | Rejected | Expired | Failed | Unfinished | Max launch lag P95 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 216 | 216 | 0 | 0 | 0 | 0 | 25.644 |
| steady | weighted-drr | 216 | 216 | 0 | 0 | 0 | 0 | 27.471 |
| steady | slack-fair | 216 | 216 | 0 | 0 | 0 | 0 | 21.207 |
| burst | fifo | 216 | 139 | 6 | 70 | 0 | 1 | 23.940 |
| burst | weighted-drr | 216 | 156 | 6 | 53 | 0 | 1 | 19.150 |
| burst | slack-fair | 216 | 165 | 6 | 44 | 0 | 1 | 22.715 |

The primary evidence is `manifest.json` and the JSONL trial archive. `summary.json` includes every paired delta and per-trial outcomes.
