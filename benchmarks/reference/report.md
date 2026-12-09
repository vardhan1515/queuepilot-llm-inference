# QueuePilot synthetic benchmark

Source revision `b9623cd005e019fd2cbe683e064927bb9668e1b2`. CPython 3.12.10 on Windows-11-10.0.26300-SP0.

Discrete-event CPU simulation with three heterogeneous mock workers. The numbers below describe the simulation.
All policies used paired seeds 11, 29, 47, 61, 89, 96 arrivals per run, 0.25 s warm-up, and 1.25 s maximum drain. The interval is a 95% paired bootstrap across seeds.

| Workload | Offered rate | FIFO goodput | SlackFair goodput | Paired vs FIFO | Paired vs least work |
| --- | ---: | ---: | ---: | --- | --- |
| steady | 24 | 24.00 | 24.00 | +0.00 [+0.00, +0.00] | +0.00 [+0.00, +0.00] |
| steady | 72 | 18.09 | 44.49 | +26.40 [+21.42, +31.38] | +27.88 [+22.89, +33.42] |
| bursty | 24 | 18.56 | 21.33 | +2.77 [+1.79, +3.85] | +2.52 [+1.72, +3.37] |
| bursty | 72 | 28.00 | 38.30 | +10.30 [+6.90, +14.46] | +10.55 [+7.93, +13.17] |
| step | 24 | 20.82 | 22.37 | +1.55 [+0.72, +2.38] | +1.55 [+0.76, +2.23] |
| step | 72 | 30.08 | 41.62 | +11.55 [+8.12, +14.75] | +11.47 [+10.64, +12.10] |
| skew | 24 | 25.14 | 25.14 | +0.00 [+0.00, +0.00] | -0.05 [-0.16, +0.00] |
| skew | 72 | 20.13 | 46.16 | +26.03 [+22.42, +29.62] | +25.84 [+22.88, +28.62] |
| worker-loss | 24 | 23.48 | 23.54 | +0.05 [-0.16, +0.32] | +0.05 [+0.00, +0.16] |
| worker-loss | 72 | 20.77 | 40.32 | +19.55 [+15.39, +22.98] | +19.17 [+15.10, +23.32] |

Goodput is requests meeting both latency objectives per second of the observation window. Offered requests that were rejected, expired, failed, or unfinished cannot contribute to goodput.

## High-load policy breakdown

Each row gives the mean across five seeds at 72 requests/s within that workload.

| Workload | Policy | Goodput | Completed | Rejected | p95 E2E (ms) | Weighted fairness |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| steady | fifo | 18.09 | 45.00 | 6.67% | 356.65 | 0.87 |
| steady | round-robin | 16.80 | 43.40 | 6.67% | 346.01 | 0.84 |
| steady | least-inflight | 16.62 | 43.20 | 6.67% | 350.71 | 0.86 |
| steady | least-estimated-work | 16.62 | 43.20 | 6.67% | 350.71 | 0.86 |
| steady | weighted-drr | 26.77 | 50.20 | 2.56% | 319.72 | 0.98 |
| steady | request-count-drr | 24.37 | 46.60 | 4.10% | 335.20 | 0.94 |
| steady | slack-fair | 44.49 | 53.00 | 0.77% | 281.36 | 0.98 |
| steady | capped-unbounded | 5.54 | 77.00 | 0.00% | 1146.50 | 0.83 |
| steady | bounded-no-slo | 18.09 | 45.00 | 6.67% | 356.65 | 0.87 |
| steady | background-shedding | 33.05 | 56.00 | 21.54% | 268.75 | 0.91 |
| bursty | fifo | 28.00 | 40.00 | 19.07% | 329.44 | 0.80 |
| bursty | round-robin | 27.36 | 40.60 | 18.44% | 319.74 | 0.80 |
| bursty | least-inflight | 27.74 | 39.80 | 18.86% | 327.24 | 0.77 |
| bursty | least-estimated-work | 27.74 | 39.80 | 18.86% | 327.24 | 0.77 |
| bursty | weighted-drr | 31.14 | 43.20 | 15.63% | 302.09 | 0.94 |
| bursty | request-count-drr | 30.16 | 41.60 | 16.52% | 319.56 | 0.87 |
| bursty | slack-fair | 38.30 | 44.60 | 11.65% | 301.79 | 0.89 |
| bursty | capped-unbounded | 6.56 | 68.00 | 0.00% | 1159.81 | 0.83 |
| bursty | bounded-no-slo | 28.00 | 40.00 | 19.07% | 329.44 | 0.80 |
| bursty | background-shedding | 30.84 | 46.00 | 25.81% | 279.97 | 0.91 |
| step | fifo | 30.08 | 46.20 | 27.90% | 344.25 | 0.81 |
| step | round-robin | 29.59 | 45.00 | 28.43% | 340.59 | 0.82 |
| step | least-inflight | 30.15 | 44.20 | 27.67% | 325.00 | 0.80 |
| step | least-estimated-work | 30.15 | 44.20 | 27.67% | 325.00 | 0.80 |
| step | weighted-drr | 36.74 | 49.00 | 24.05% | 295.66 | 0.89 |
| step | request-count-drr | 34.27 | 48.20 | 24.74% | 312.75 | 0.92 |
| step | slack-fair | 41.62 | 49.60 | 17.54% | 278.88 | 0.92 |
| step | capped-unbounded | 24.00 | 80.60 | 0.00% | 1113.55 | 0.82 |
| step | bounded-no-slo | 30.08 | 46.20 | 27.90% | 344.25 | 0.81 |
| step | background-shedding | 35.07 | 50.40 | 32.27% | 262.66 | 0.94 |
| skew | fifo | 20.13 | 41.60 | 18.84% | 343.25 | 0.75 |
| skew | round-robin | 20.59 | 41.60 | 18.24% | 339.17 | 0.80 |
| skew | least-inflight | 20.32 | 41.60 | 18.54% | 348.11 | 0.76 |
| skew | least-estimated-work | 20.32 | 41.60 | 18.54% | 348.11 | 0.76 |
| skew | weighted-drr | 24.35 | 43.20 | 16.55% | 342.70 | 0.79 |
| skew | request-count-drr | 22.76 | 42.40 | 16.84% | 319.48 | 0.85 |
| skew | slack-fair | 46.16 | 51.00 | 3.13% | 272.57 | 0.85 |
| skew | capped-unbounded | 6.11 | 76.20 | 0.00% | 1141.20 | 0.77 |
| skew | bounded-no-slo | 20.13 | 41.60 | 18.84% | 343.25 | 0.75 |
| skew | background-shedding | 30.74 | 53.40 | 23.03% | 282.76 | 0.75 |
| worker-loss | fifo | 20.77 | 41.80 | 14.99% | 348.56 | 0.81 |
| worker-loss | round-robin | 21.50 | 40.80 | 16.03% | 341.47 | 0.82 |
| worker-loss | least-inflight | 21.16 | 42.00 | 15.25% | 347.61 | 0.83 |
| worker-loss | least-estimated-work | 21.16 | 42.00 | 15.25% | 347.61 | 0.83 |
| worker-loss | weighted-drr | 30.08 | 48.40 | 9.08% | 318.98 | 0.98 |
| worker-loss | request-count-drr | 26.65 | 44.40 | 10.84% | 324.43 | 0.94 |
| worker-loss | slack-fair | 40.32 | 49.40 | 3.44% | 290.76 | 0.96 |
| worker-loss | capped-unbounded | 7.33 | 75.80 | 0.00% | 1157.05 | 0.83 |
| worker-loss | bounded-no-slo | 20.77 | 41.80 | 14.99% | 348.56 | 0.81 |
| worker-loss | background-shedding | 26.76 | 50.00 | 26.40% | 282.44 | 0.96 |

A dash indicates insufficient observations. The raw summary also includes per-class attainment, queue waiting, TPOT, per-tenant slowdown when an isolated pair exists, and measured recovery windows.
