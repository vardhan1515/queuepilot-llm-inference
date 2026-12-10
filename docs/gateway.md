# Gateway architecture and reliability contract

## Execution model

The initial deployment is one Python process with one shared scheduler, in-memory queues, and configurable local workers. Keep API parsing, admission, queue ordering, worker selection, and adapter I/O behind separate interfaces so the simulator can exercise the same policy logic. The scheduler owns queue and slot reservations. Reserve a slot and debit budgets atomically before handing a request to an adapter. Release them once in terminal cleanup and keep network I/O outside the critical section. Use monotonic time for durations and deadlines. An interrupted gateway process loses its in-memory queue.

The persistence layer stores tenant and worker configuration, experiment manifests, and summary results. Keep per-request events in JSONL and telemetry off the dispatch path. When PostgreSQL is unavailable, continue serving against the last configuration already loaded in memory and return a structured error for metadata writes. A cold start without usable configuration stays unready.

## Local worker registry and FIFO dispatch

Each configured worker has a unique ID and endpoint, model, context budget, and concurrency cap. The local registry accepts explicit `http://127.0.0.1:<port>` endpoints and disables redirects and environment proxies. It probes `/health/ready` at startup and after each one-second polling interval. Connect failures make a worker ineligible until a probe succeeds. A probe reflects a point in time, so an eligible worker can still fail during dispatch.

The scheduler checks the requested model and estimates context as the sum of whitespace-delimited input words, at least one per message, plus the requested `max_tokens`. It uses the same estimate for outstanding work. The estimate is a deterministic proxy for the mock backend. Production tokenization and model revision checks require backend-specific adapters.

Requests enter a bounded queue after body validation. A full worker is skipped if another compatible worker has capacity. If all compatible workers are full, the request waits up to the configured queue timeout in bounded defer mode. A full queue yields `429 queue_full` and an expired ticket yields `504 queue_expired`. A queue length of zero rejects requests that require waiting. Strict FIFO can leave slots idle for other models while the head request waits for a compatible worker.

Worker selection is independent of queue order. `fixed` chooses the first eligible worker in configuration order. `round-robin` advances from the previous assignment, skipping ineligible workers. `least-inflight` minimizes active request count, and `least-estimated-work` minimizes the sum of initial work estimates for active requests. Both load-based policies resolve ties in configuration order. Successful responses include `X-QueuePilot-Worker` and `X-QueuePilot-Routing-Policy` for local inspection.

## Tenant admission and scheduling

An `[access]` configuration enables bearer authentication and requires distinct tenant and admin SHA-256 digests for high-entropy generated keys. The key is the source of tenant identity. A caller-supplied tenant must match that identity, and the first configured SLO profile is the default. Profile authorization precedes dispatch. Tenant credentials and SLO headers stay at the gateway. With no `[access]` block the host-native loopback demo accepts unnamed requests.

The scheduler charges a tenant request slot, global request count, and estimated work when a request is admitted. Charges include queued and dispatched work and return once after expiry, cancellation, success, or failure. `defer` permits bounded waits, `reject` refuses requests without immediate capacity, and `shed-background` refuses background waits while allowing bounded interactive waits. A fresh active-work estimate can supply `Retry-After` on overload. The SLO starts at admission and constrains both queue wait and worker response time.

Queue order defaults to `fifo`. Weighted deficit round robin (`weighted-drr`) visits backlogged tenants in rotation, charging estimated work against a quantum multiplied by tenant weight. Idle tenants lose their accumulated credit, and a tenant whose head cannot currently dispatch gives other tenants a turn. `slack-fair` retains the weighted outer decision and ranks eligible work within each tenant by remaining time minus estimated service and wait. Each worker updates an EWMA of seconds per estimated work unit after successful completions. Cold or stale estimates fall back to arrival order. SlackFair can reject requests that exceed their remaining budget when `reject_infeasible` is enabled.

`edf` chooses the earliest absolute deadline from the dispatchable queue. `least-slack` uses the lowest remaining time minus predicted service. Both baselines keep arrival order for ties, and requests without a usable ranking follow those with known rankings.

`deadline-fair` is experimental. It retains weighted DRR across tenants and uses a service estimate to group each tenant's dispatchable requests by predicted deadline feasibility. Within a group, smaller deadline margins relative to service time have priority. The `deadline_fair_uncertainty_seconds` setting controls the prediction band and defaults to zero. If the oldest dispatchable ticket in a tenant's queue reaches `deadline_fair_max_wait_seconds` (default one second), it becomes that tenant's candidate. Queue expiry and the outer tenant decision still apply. Missing deadline or service predictions use arrival order within the affected tenant. The public response header `X-QueuePilot-Queue-Policy` reports the effective policy.

## Inference API

The initial `POST /v1/chat/completions` subset accepts `model`, text `messages`, `max_tokens`, `temperature`, and `stream`. Support one choice and document unsupported fields. Use bearer authentication to resolve the tenant and authorize the optional `X-QueuePilot-SLO` profile. An optional `X-QueuePilot-Tenant` header must match the resolved identity. Generate a request ID if needed, validate caller-provided IDs, and return the request ID in the response. Carry a separate internal identifier for accounting and per-attempt correlation.

Streaming uses `text/event-stream`: JSON chat-completion chunks and a terminal `[DONE]` after successful completion. Validate upstream framing and the initial event before committing response headers. Failures before response start use a JSON error envelope with a stable code and request ID. Once response headers are sent, the HTTP status is fixed. A late failure emits a structured SSE error where the connection permits and closes without `[DONE]`. Track response start separately from first output because role or metadata chunks can come first.

| Condition | Contract |
| --- | --- |
| Malformed input or unsupported parameter | `400` with a stable validation code |
| Estimated context exceeds all workers for the model | `400` with `context_exceeded` |
| Missing or invalid credential | `401` |
| Tenant mismatch or disallowed SLO | `403` |
| Body too large | `413`, including a streamed body without `Content-Length` |
| Unknown model | `404` |
| Tenant/global budget exceeded or infeasible estimated deadline | `429`, with `Retry-After` when an estimate is available |
| Previously admitted request ages out before dispatch | `504` with a queue-expiry code |
| Configured model has no eligible backend | `503` unless bounded deferral applies |
| Upstream failure before response start | `502` for an upstream failure or `504` for an upstream timeout, after any permitted retry |

`/health/live` represents a functioning process. `/health/ready` requires valid startup configuration and at least one eligible worker, independent of a temporary full queue. Administrative worker, policy, and experiment routes require a separate admin credential. Publish endpoint examples when each route becomes usable.

## Lifecycle and recovery

`received → admitted → queued → dispatched → response started → streaming → succeeded`. Record first content separately and allow an explicit terminal transition to rejected, expired, cancelled, or failed where applicable. A non-streaming response also reaches exactly one terminal state. Centralize the state transition and reservation release so deadline, disconnect, and completion races settle once.

| Event | Required behavior |
| --- | --- |
| Disconnect while queued | Remove the request and release its queued request/token reservations. |
| Disconnect after dispatch | Cancel the adapter and close the upstream response. Record an abandoned request where the adapter cannot confirm cancellation. |
| Pre-response retryable failure | Permit at most one retry on a different compatible worker, within the original deadline, when the adapter can establish the attempt did not execute or its contract explicitly allows safe replay. Re-enter the same capacity and accounting rules. |
| Ambiguous upstream timeout/connection drop | Treat as failure unless the adapter contract establishes safe replay. |
| Headers or chunks already committed | End the stream according to the late-failure contract. Automatic retries are prohibited. |
| Worker draining or breaker open | Block new reservations. Existing streams on a draining worker may finish. Allow bounded probes after the breaker cooldown. |
| Worker failure or restart | Recompute eligible candidates and release failed reservations. Track cooldown before recovery traffic ramps up. |
| Exporter unavailable | Continue inference and bound any internal telemetry buffer. |

Eligibility includes model identifier, revision and tokenizer where known, context capacity, generation contract, protocol, health, and available slots. Use request count and estimated token work as hard queue budgets. Bounded deferral, immediate rejection and background shedding share the same budgets. Within tenant fairness, rank feasible requests by deadline slack and stable arrival order. Record the prediction confidence and fall back to the baseline for missing or stale estimates.

The localhost adapter replays connection-establishment failures and explicitly trusted pre-execution overloads. For overload replay, the worker entry must set `replay_safe_overload = true` and the worker must return exactly one `X-QueuePilot-Execution: not-started` header with `429`. The alternate must be ready and compatible, with a free slot and no older queued work. The original budget and deadline remain in force. `X-QueuePilot-Attempts` reports the attempts on returned completion responses.

Worker connection failures open the circuit immediately. Other backend failures count toward `breaker_failures`. Recovery needs a successful health probe after `breaker_cooldown`. Half-open permits one trial completion at a time. Admin draining blocks new reservations while existing responses finish. Socket closure for a cancelled request releases the gateway reservation. The adapter cannot confirm cancellation inside every remote inference process.

## Reproducible failure checks

| Scenario | Verified response and cleanup |
| --- | --- |
| Client disconnects while queued | The queued request is refunded and records one cancellation without a worker attempt. |
| Client disconnects during a stream | The gateway closes the upstream response and both servers clean up their request tasks. |
| Trusted `429` before execution | One attempt on a compatible alternate can complete under the original budget. |
| Untrusted `429`, `5xx`, or upstream timeout | One attempt. The gateway returns `429`, `502`, or `504` respectively. |
| Invalid SSE or process loss after output | An error event closes the stream without `[DONE]` and without replay. |
| Worker draining, failure, and restart | Existing streams remain associated with their original worker. Subsequent traffic uses a ready alternate. A restarted worker returns through health and breaker checks. |

Run `uv run --locked python -m pytest -q -k 'replay_safety or disconnect or circuit'` for socket and controlled-clock checks. Run `uv run --locked python scripts/check_recovery.py` for the local process rehearsal that drains, terminates, and restarts a disposable mock worker.

## Threat model and verification

- Bind the default example to loopback. Protect tenant and admin credentials, store tenant API keys as hashes, and reject spoofed tenant and SLO headers.
- Restrict worker addresses to explicit operator configuration. Verify the actual connection targets and prohibit redirects to unapproved host/port pairs. Account for DNS changes. Permit explicit localhost workers for the development demo.
- Limit body bytes, token estimates, queued work, generation length, connection time, stream size, and stream duration. Close abandoned backend connections.
- Exclude bearer tokens, prompts, outputs, and raw headers from logs, metrics, traces, and committed fixtures. Use low-cardinality aggregate metric labels and a separate correlation ID for traces.
- Cover empty and conflicting request inputs, oversized chunked bodies, tenant isolation, worker address restrictions, response framing, bounded admission, and cleanup on cancellation with automated tests. Validate streaming and disconnect behavior over actual localhost sockets.
