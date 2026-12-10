# QueuePilot v0.4 CPU study

Goodput counts requests meeting both SLOs per offered-window second. Seed pairs define the 95% bootstrap interval.

| Cell | Paired seeds | WDRR goodput | DeadlineFair goodput | Delta and paired 95% interval |
| --- | ---: | ---: | ---: | --- |
| code/overload/balanced | 24 | 0.524 | 0.551 | +0.027 [-0.032, +0.081] |
| conversation/overload/balanced | 6 | 0.868 | 0.831 | -0.038 [-0.208, +0.132] |
| conversation/saturation/heavy-hitter | 6 | 0.645 | 0.708 | +0.063 [+0.000, +0.157] |

## Primary promotion checks

- Relative goodput — met
- Goodput interval — unmet
- Tenant slo — met
- Aging — met
- Fairness — met
- Paired fairness observations — 22 seeds with contention observations for both policies.

DeadlineFair remains experimental. Use WDRR as the reference when tenant weighting is required.

## Secondary six-policy comparison

This exploratory subset uses the first six primary seeds and a matched input set for all six policies.

| Policy | Seeds | Mean goodput (req/s) | Mean offered goodput share |
| --- | ---: | ---: | ---: |
| fifo | 6 | 0.705 | 54.2% |
| weighted-drr | 6 | 0.705 | 54.2% |
| slack-fair | 6 | 0.651 | 50.0% |
| edf | 6 | 0.651 | 50.0% |
| least-slack | 6 | 0.669 | 51.4% |
| deadline-fair | 6 | 0.669 | 51.4% |

The raw archive includes every offer. The summary contains paired guardrail observations, request-level pooled latency summaries, and offered-denominator outcomes.
