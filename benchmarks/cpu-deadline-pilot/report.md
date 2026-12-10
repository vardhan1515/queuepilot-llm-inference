# QueuePilot real CPU scheduling evaluation

Pilot on two identical local llama.cpp workers with 4 threads and one slot each.
2 paired seeds per condition. Each policy sees the same offered workload and admission limits.

Goodput counts requests meeting both the first-text and end-to-end objectives per second of the arrival window.
Latency quantiles pool completed requests across seeds. Outcome shares use all offered requests.
The token fairness index uses weight-normalized prompt and output tokens for completed requests across the entire offered cohort.

| Condition | Policy | Goodput (req/s) | SLO share (%) | Rejected (%) | Pooled first text P95 (ms) | Pooled E2E P95 (ms) | Token fairness | Tenant A within-SLO (%) | Tenant B within-SLO (%) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 1.045 | 94.444 | 0.000 | 894.750 | 1313.000 | 0.788 | 100.000 | 90.000 |
| steady | weighted-drr | 1.075 | 97.222 | 0.000 | 878.750 | 1301.000 | 0.788 | 95.000 | 100.000 |
| steady | slack-fair | 1.106 | 100.000 | 0.000 | 823.750 | 1195.500 | 0.788 | 100.000 | 100.000 |
| steady | edf | 1.075 | 97.222 | 0.000 | 871.000 | 1269.250 | 0.788 | 100.000 | 95.000 |
| steady | least-slack | 1.106 | 100.000 | 0.000 | 820.000 | 1199.000 | 0.788 | 100.000 | 100.000 |
| steady | deadline-fair | 1.106 | 100.000 | 0.000 | 875.000 | 1273.750 | 0.788 | 100.000 | 100.000 |
| burst | fifo | 0.779 | 41.667 | 0.000 | 3113.800 | 3515.300 | 0.729 | 36.508 | 44.949 |
| burst | weighted-drr | 0.670 | 36.111 | 0.000 | 3187.600 | 3655.600 | 0.757 | 29.365 | 40.404 |
| burst | slack-fair | 0.725 | 38.889 | 0.000 | 3305.950 | 3835.400 | 0.786 | 36.508 | 40.404 |
| burst | edf | 0.779 | 41.667 | 0.000 | 3307.900 | 3748.550 | 0.794 | 36.508 | 44.949 |
| burst | least-slack | 0.729 | 38.889 | 0.000 | 3422.500 | 3875.000 | 0.772 | 36.508 | 39.394 |
| burst | deadline-fair | 0.833 | 44.444 | 0.000 | 3428.150 | 3877.450 | 0.767 | 36.508 | 49.495 |

## Completion-conditioned pooled latency

| Condition | Policy | Samples | First text p50 / p95 / p99 (ms) | E2E p50 / p95 / p99 (ms) |
| --- | --- | ---: | --- | --- |
| steady | fifo | 36 | 477.000 / 894.750 / 1129.600 | 609.500 / 1313.000 / 1660.150 |
| steady | weighted-drr | 36 | 421.500 / 878.750 / 951.750 | 563.000 / 1301.000 / 1424.800 |
| steady | slack-fair | 36 | 398.000 / 823.750 / 889.550 | 531.000 / 1195.500 / 1306.300 |
| steady | edf | 36 | 421.500 / 871.000 / 1009.750 | 554.500 / 1269.250 / 1478.400 |
| steady | least-slack | 36 | 382.500 / 820.000 / 853.750 | 507.500 / 1199.000 / 1244.750 |
| steady | deadline-fair | 36 | 414.000 / 875.000 / 885.400 | 546.500 / 1273.750 / 1317.150 |
| burst | fifo | 27 | 968.000 / 3113.800 / 3781.320 | 1188.000 / 3515.300 / 4130.340 |
| burst | weighted-drr | 29 | 922.000 / 3187.600 / 3745.360 | 1141.000 / 3655.600 / 4157.920 |
| burst | slack-fair | 28 | 968.500 / 3305.950 / 3693.000 | 1195.000 / 3835.400 / 4266.680 |
| burst | edf | 30 | 1031.000 / 3307.900 / 3472.740 | 1211.000 / 3748.550 / 3930.380 |
| burst | least-slack | 31 | 937.000 / 3422.500 / 3800.200 | 1125.000 / 3875.000 / 4186.200 |
| burst | deadline-fair | 28 | 820.000 / 3428.150 / 3732.080 | 1055.000 / 3877.450 / 4131.450 |

## Paired goodput differences

Positive differences favor DeadlineFair. Units are SLO-compliant requests per second.

| Condition | Baseline | Mean | Median | 95% paired bootstrap interval |
| --- | --- | ---: | ---: | --- |
| steady | fifo | 0.061 | 0.061 | [0.000, 0.123] |
| steady | weighted-drr | 0.031 | 0.031 | [0.000, 0.061] |
| steady | slack-fair | 0.000 | 0.000 | [0.000, 0.000] |
| steady | edf | 0.031 | 0.031 | [0.000, 0.061] |
| steady | least-slack | 0.000 | 0.000 | [0.000, 0.000] |
| burst | fifo | 0.054 | 0.054 | [0.000, 0.108] |
| burst | weighted-drr | 0.162 | 0.162 | [0.000, 0.324] |
| burst | slack-fair | 0.108 | 0.108 | [0.000, 0.216] |
| burst | edf | 0.054 | 0.054 | [0.000, 0.108] |
| burst | least-slack | 0.104 | 0.104 | [0.100, 0.108] |

## Outcome accounting

Counts sum all trials in each condition. Launch lag is the largest trial-level P95 in the group.

| Condition | Policy | Offered | Completed | Rejected | Expired | Failed | Unfinished | Max launch lag P95 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 36 | 36 | 0 | 0 | 0 | 0 | 15.908 |
| steady | weighted-drr | 36 | 36 | 0 | 0 | 0 | 0 | 15.632 |
| steady | slack-fair | 36 | 36 | 0 | 0 | 0 | 0 | 13.958 |
| steady | edf | 36 | 36 | 0 | 0 | 0 | 0 | 19.025 |
| steady | least-slack | 36 | 36 | 0 | 0 | 0 | 0 | 19.977 |
| steady | deadline-fair | 36 | 36 | 0 | 0 | 0 | 0 | 21.910 |
| burst | fifo | 36 | 27 | 0 | 9 | 0 | 0 | 12.356 |
| burst | weighted-drr | 36 | 29 | 0 | 7 | 0 | 0 | 13.963 |
| burst | slack-fair | 36 | 28 | 0 | 8 | 0 | 0 | 20.970 |
| burst | edf | 36 | 30 | 0 | 6 | 0 | 0 | 14.611 |
| burst | least-slack | 36 | 31 | 0 | 5 | 0 | 0 | 11.948 |
| burst | deadline-fair | 36 | 28 | 0 | 8 | 0 | 0 | 18.817 |

## First reservation diagnostics

A negative margin means the predicted service exceeded the deadline budget at reservation.
A viable alternative had a nonnegative predicted margin and an available compatible slot in the same tenant's queue.
The counts describe decisions under the frozen predictor. They do not establish what an alternative would have achieved.

| Condition | Policy | Observed offers | Queued | Reserved | Known margin | Negative margin | With viable alternative | Also missed SLO |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 36 | 0 | 36 | 36 | 0 | 0 | 0 |
| steady | weighted-drr | 36 | 0 | 36 | 36 | 0 | 0 | 0 |
| steady | slack-fair | 36 | 0 | 36 | 36 | 0 | 0 | 0 |
| steady | edf | 36 | 0 | 36 | 36 | 0 | 0 | 0 |
| steady | least-slack | 36 | 0 | 36 | 36 | 0 | 0 | 0 |
| steady | deadline-fair | 36 | 0 | 36 | 36 | 0 | 0 | 0 |
| burst | fifo | 36 | 24 | 27 | 27 | 5 | 1 | 1 |
| burst | weighted-drr | 36 | 24 | 29 | 29 | 8 | 4 | 4 |
| burst | slack-fair | 36 | 24 | 28 | 28 | 8 | 5 | 5 |
| burst | edf | 36 | 24 | 30 | 30 | 10 | 6 | 6 |
| burst | least-slack | 36 | 25 | 31 | 31 | 10 | 5 | 5 |
| burst | deadline-fair | 36 | 24 | 28 | 28 | 4 | 1 | 1 |

The primary evidence is `manifest.json` and the JSONL trial archive. `summary.json` includes every paired delta and per-trial outcomes.
