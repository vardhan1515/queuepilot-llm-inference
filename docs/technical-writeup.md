# QueuePilot | LLM Inference Scheduling & Reliability Platform

QueuePilot is a CPU-first inference gateway and experiment lab. It tests how admission limits, fairness, and worker loss affect latency objectives under load. It uses a shared scheduler for live localhost traffic and deterministic simulation so the experiments exercise the same queue and worker selection rules as the gateway.

## Admission and fairness

The gateway resolves tenant identity from a bearer key and authorizes the requested SLO. Admission charges a bounded tenant request count and a global amount of estimated work. The charge covers both queued and dispatched requests. Worker reservations enforce model and context compatibility and remain held through the end of a stream. Weighted deficit round robin gives backlogged tenants a share based on the estimated cost of each request. SlackFair applies the same tenant weighting and orders eligible work within a tenant by remaining slack. Cold and stale estimates use arrival order.

## Failure handling

Streaming forwards a validated initial event before committing response headers. After those headers go out, a broken stream can emit an error and close without replay. A connection failure before the backend starts, or an explicitly trusted pre-execution overload, can use one compatible alternate under the original deadline and admission budget. The local process rehearsal also verifies draining, abrupt worker loss after output, alternate routing and recovery through the circuit breaker. [Gateway contract and failure matrix](gateway.md)

## Evidence and limits

The paired benchmark ran 500 simulations using the same five arrival seeds for each policy. Under the high-rate burst workload, SlackFair averaged 38.30 requests/s meeting both latency objectives, compared with 28.00 for FIFO. The paired mean difference was 10.30 requests/s with a 95% bootstrap interval of 6.90 to 14.46. The lower-rate steady workload showed no goodput gain. Estimated-token weighting improved slowdown in some cases and worsened it in others. Bounded queueing shortened the completed-request tail in the high-rate burst workload while increasing explicit rejection. [Raw records and reproducible results](../benchmarks/reference/README.md)

Those workloads use fixed mock service curves and word-based costs. They illustrate policy behavior under defined conditions. A separate Windows localhost check through llama.cpp and a Qwen 0.5B CPU model validated completion and streaming framing, disconnect cleanup, and a stopped worker. [Pinned CPU-model check](cpu-model.md)

The gateway runs in one process. A gateway restart can lose queued requests. Backend cancellation depends on what the adapter and worker can observe. The local metadata database persists configurations and experiments independently of the gateway's admitted queue. [Observability and metadata](metadata.md)
