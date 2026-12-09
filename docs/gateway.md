# Gateway architecture and reliability contract

## Execution model

The initial deployment is one Python process with one shared scheduler, in-memory queues, and configurable local workers. Keep API parsing, admission, queue ordering, worker selection, and adapter I/O behind separate interfaces so the simulator can exercise the same policy logic. The scheduler owns queue and slot reservations. Reserve a slot and debit budgets atomically before handing a request to an adapter. Release them once in terminal cleanup and keep network I/O outside the critical section. Use monotonic time for durations and deadlines. An interrupted gateway process loses its in-memory queue.

The persistence layer stores tenant and worker configuration, experiment manifests, and summary results. Keep per-request events in JSONL and telemetry off the dispatch path. When PostgreSQL is unavailable, continue serving against the last configuration already loaded in memory and return a structured error for metadata writes. A cold start without usable configuration stays unready.

## Inference API

The initial `POST /v1/chat/completions` subset accepts `model`, text `messages`, `max_tokens`, `temperature`, and `stream`. Support one choice and document unsupported fields. Use bearer authentication to resolve the tenant and authorize the optional `X-QueuePilot-SLO` profile. An optional `X-QueuePilot-Tenant` header must match the resolved identity. Generate a request ID if needed, validate caller-provided IDs, and return the request ID in the response. Carry a separate internal identifier for accounting and per-attempt correlation.

Streaming uses `text/event-stream`: JSON chat-completion chunks and a terminal `[DONE]` after successful completion. Validate upstream framing and the initial event before committing response headers. Failures before response start use a JSON error envelope with a stable code and request ID. Once response headers are sent, the HTTP status is fixed. A late failure emits a structured SSE error where the connection permits and closes without `[DONE]`. Track response start separately from first output because role or metadata chunks can come first.

| Condition | Contract |
| --- | --- |
| Malformed input or unsupported parameter | `400` with a stable validation code |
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

## Threat model and verification

- Bind the default example to loopback. Protect tenant and admin credentials, store tenant API keys as hashes, and reject spoofed tenant and SLO headers.
- Restrict worker addresses to explicit operator configuration. Verify the actual connection targets and prohibit redirects to unapproved host/port pairs. Account for DNS changes. Permit explicit localhost workers for the development demo.
- Limit body bytes, token estimates, queued work, generation length, connection time, stream size, and stream duration. Close abandoned backend connections.
- Exclude bearer tokens, prompts, outputs, and raw headers from logs, metrics, traces, and committed fixtures. Use low-cardinality aggregate metric labels and a separate correlation ID for traces.
- Cover empty and conflicting request inputs, oversized chunked bodies, tenant isolation, worker address restrictions, response framing, bounded admission, and cleanup on cancellation with automated tests. Validate streaming and disconnect behavior over actual localhost sockets.
