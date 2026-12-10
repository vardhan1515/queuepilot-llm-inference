# Azure-shaped CPU gateway pilot

Two workload profiles, four balanced load levels, and two additional tenant mixes at saturation. Each cell uses two paired seeds and the same open-loop offers for both policies.

Goodput is requests meeting both SLOs per offered-window second. Tenant SLO rates use all the tenant's offers. Contention fairness is Jain's index over weighted estimated work reserved while both tenants were queued. Cells without contention have no fairness estimate.

| Workload | Load | Mix | Offers/s | WDRR goodput | DeadlineFair goodput | Paired delta | WDRR / DeadlineFair fairness |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| code | underload | balanced | 0.651 | 0.407 | 0.353 | -0.054 | n/a / n/a |
| code | near-capacity | balanced | 0.922 | 0.499 | 0.461 | -0.038 | n/a / n/a |
| code | saturation | balanced | 1.085 | 0.452 | 0.542 | +0.090 | n/a / n/a |
| code | saturation | weighted | 1.085 | 0.452 | 0.452 | +0.000 | n/a / n/a |
| code | saturation | heavy-hitter | 1.085 | 0.407 | 0.497 | +0.090 | 0.500 / 0.500 |
| code | overload | balanced | 1.302 | 0.542 | 0.651 | +0.108 | 0.990 / 0.702 |
| conversation | underload | balanced | 0.680 | 0.538 | 0.566 | +0.028 | n/a / n/a |
| conversation | near-capacity | balanced | 0.963 | 0.642 | 0.682 | +0.040 | n/a / n/a |
| conversation | saturation | balanced | 1.133 | 0.850 | 0.850 | +0.000 | 0.500 / n/a |
| conversation | saturation | weighted | 1.133 | 0.708 | 0.802 | +0.094 | n/a / n/a |
| conversation | saturation | heavy-hitter | 1.133 | 0.850 | 0.661 | -0.189 | 0.500 / 0.500 |
| conversation | overload | balanced | 1.359 | 0.793 | 0.963 | +0.170 | 0.998 / 0.500 |

## Saturation tenant SLO share

| Workload | Mix | Policy | Tenant A | Tenant B |
| --- | --- | --- | ---: | ---: |
| code | balanced | weighted-drr | 50.0% | 33.3% |
| code | balanced | deadline-fair | 58.3% | 41.7% |
| code | weighted | weighted-drr | 50.0% | 33.3% |
| code | weighted | deadline-fair | 41.7% | 41.7% |
| code | heavy-hitter | weighted-drr | 40.0% | 25.0% |
| code | heavy-hitter | deadline-fair | 45.0% | 50.0% |
| conversation | balanced | weighted-drr | 75.0% | 75.0% |
| conversation | balanced | deadline-fair | 75.0% | 75.0% |
| conversation | weighted | weighted-drr | 58.3% | 66.7% |
| conversation | weighted | deadline-fair | 66.7% | 75.0% |
| conversation | heavy-hitter | weighted-drr | 75.0% | 75.0% |
| conversation | heavy-hitter | deadline-fair | 60.0% | 50.0% |

This exploratory pilot has two paired seeds per cell. Use the seed deltas and sample standard deviations to plan a larger study. The sweep does not determine a policy recommendation.
