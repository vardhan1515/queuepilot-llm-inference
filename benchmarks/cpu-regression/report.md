# QueuePilot real CPU scheduling evaluation

Primary on two identical local llama.cpp workers with 4 threads and one slot each.
12 paired seeds per condition. Each policy sees the same offered workload and admission limits.

Goodput counts requests meeting both the first-text and end-to-end objectives per second of the arrival window.
P95 values are averaged trial-level percentiles for completed requests. Rejections use all offered requests.
The token fairness index uses weight-normalized prompt and output tokens for completed requests across the entire offered cohort.

| Condition | Policy | Goodput (req/s) | SLO share (%) | Rejected (%) | First text P95 (ms) | Completed P95 (ms) | Token fairness | Tenant A within-SLO (%) | Tenant B within-SLO (%) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 1.075 | 97.222 | 0.000 | 895.887 | 1305.446 | 0.850 | 95.344 | 98.958 |
| steady | weighted-drr | 1.096 | 99.074 | 0.000 | 849.125 | 1242.200 | 0.850 | 98.665 | 100.000 |
| steady | slack-fair | 1.096 | 99.074 | 0.000 | 857.779 | 1253.375 | 0.850 | 98.125 | 100.000 |
| burst | fifo | 0.574 | 24.074 | 4.167 | 2987.171 | 3406.004 | 0.846 | 20.829 | 30.645 |
| burst | weighted-drr | 0.601 | 24.537 | 3.241 | 3243.683 | 3661.433 | 0.904 | 23.005 | 29.950 |
| burst | slack-fair | 0.537 | 23.148 | 4.167 | 3352.954 | 3781.429 | 0.923 | 21.448 | 27.173 |

## Paired goodput differences

Positive differences favor SlackFair. Units are SLO-compliant requests per second.

| Condition | Baseline | Mean | Median | 95% paired bootstrap interval |
| --- | --- | ---: | ---: | --- |
| steady | fifo | 0.020 | 0.000 | [0.000, 0.041] |
| steady | weighted-drr | 0.000 | 0.000 | [-0.020, 0.020] |
| burst | fifo | -0.037 | 0.000 | [-0.121, 0.030] |
| burst | weighted-drr | -0.063 | 0.000 | [-0.156, 0.006] |

## Outcome accounting

Counts sum all trials in each condition. Launch lag is the largest trial-level P95 in the group.

| Condition | Policy | Offered | Completed | Rejected | Expired | Failed | Unfinished | Max launch lag P95 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 216 | 216 | 0 | 0 | 0 | 0 | 24.053 |
| steady | weighted-drr | 216 | 216 | 0 | 0 | 0 | 0 | 25.368 |
| steady | slack-fair | 216 | 216 | 0 | 0 | 0 | 0 | 16.058 |
| burst | fifo | 216 | 138 | 9 | 68 | 1 | 0 | 20.255 |
| burst | weighted-drr | 216 | 149 | 7 | 59 | 0 | 1 | 20.916 |
| burst | slack-fair | 216 | 159 | 9 | 47 | 0 | 1 | 24.581 |

## First reservation diagnostics

A negative margin means the predicted service exceeded the deadline budget at reservation.
A viable alternative had a nonnegative predicted margin and an available compatible slot in the same tenant's queue.
The counts describe decisions under the frozen predictor. They do not establish what an alternative would have achieved.

| Condition | Policy | Observed offers | Queued | Reserved | Known margin | Negative margin | With viable alternative | Also missed SLO |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 216 | 0 | 216 | 216 | 0 | 0 | 0 |
| steady | weighted-drr | 216 | 0 | 216 | 216 | 0 | 0 | 0 |
| steady | slack-fair | 216 | 0 | 216 | 216 | 0 | 0 | 0 |
| burst | fifo | 215 | 163 | 138 | 138 | 39 | 24 | 24 |
| burst | weighted-drr | 216 | 165 | 150 | 150 | 53 | 32 | 32 |
| burst | slack-fair | 216 | 163 | 160 | 160 | 63 | 47 | 47 |

The primary evidence is `manifest.json` and the JSONL trial archive. `summary.json` includes every paired delta and per-trial outcomes.
