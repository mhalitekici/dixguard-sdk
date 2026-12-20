# DixGuard SDK telemetry protocol 2

Protocol 2 is additive. GET /v1/connection with X-DixGuard-Protocol: 2 authenticates as before and returns project_id, protocol_version: 2, capabilities: ["heartbeat", "spans"], event_batch_limit, request_bytes, heartbeat_stale_seconds, and heartbeat_offline_seconds. Requests without the opt-in still receive only project_id. The project is derived from the Bearer key. An absent version or capability means it is unavailable. A 0.2 SDK exposes negotiated capabilities and reports explicitly requested unsupported spans in its drop counters. A new Supervisor negotiates at startup.

| Client | Protocol 1 server | Protocol 2 server |
| --- | --- | --- |
| Published SDK 0.1.1 | Registration and execution events | Same; connectivity remains unknown without a runtime |
| SDK 0.2.0 | Legacy execution telemetry; no spans or heartbeat | Legacy execution telemetry plus negotiated capabilities |

## Heartbeat

POST /v2/heartbeats accepts protocol_version (integer 2), runtime_id (UUID), sdk_version and python_version (bounded labels), started_at (offset-aware ISO 8601), optional app_version and environment, agent_ids (array of up to 256 distinct registered UUIDs), and stopped (boolean). Runtime registrations are additive for its lifetime. Each periodic cycle can report membership in multiple bounded requests. Its metadata is immutable. Receipt time is authoritative. Stop is terminal for a runtime ID; the client uses a new UUID at startup. A successful response is 204 after commit. Default interval, stale, and offline thresholds are 15, 45, and 60 seconds. Keep interval < stale < offline. The server applies its thresholds to every replica. An agent is online if any runtime is online, otherwise stale if a runtime is stale, otherwise offline if any runtime timed out, otherwise stopped if all known runtimes stopped. With no heartbeat evidence it is unknown.

## Spans

POST /v2/spans accepts {"protocol_version":2,"spans":[...]}. Each completed span has kind (workflow, agent, llm, tool), trace_id (32 lowercase hex), span_id (16 lowercase hex), optional parent_span_id (16 lowercase hex), runtime_id (UUID), optional workflow_id, agent_id and execution_id, started_at and ended_at (offset-aware ISO 8601), duration_ms (finite, 0 to 1e15), and status (completed, failed, cancelled). Non-success may carry error_type and optional error_code. Agent spans require agent_id and execution_id. Tool spans require tool_name and tool_call_id. LLM spans require provider and model, and may supply input_tokens, output_tokens, total_tokens, finish_reason, cost_amount and cost_currency. Costs must be supplied as an amount and ISO-style three-letter uppercase currency together. Token counters are independent integers from 0 to 1e12, populated only if supplied by the caller. Text labels use bounded identifiers of up to 128 characters; workflow IDs allow up to 255. Error classifications are bounded identifiers. All-zero trace/span IDs, self-parenting, extra fields, and unknown kinds are rejected. Clock adjustment may make end timestamps earlier than start timestamps.

Each authenticated project and (trace_id, span_id) identifies one immutable span. Identical validated payloads acknowledge idempotently; reuse with different values is a conflict. Parent and execution references can arrive late or be absent permanently. Parent references resolve only in the same project and trace. Runtime IDs can appear in spans before the first heartbeat. Span telemetry contains allowlisted metadata; the SDK takes no prompt, input, response, or exception message. The SDK supports explicit propagation of version 00 traceparent across trusted application boundaries.

A batch that creates or extends a cyclic parent chain is rejected atomically with
409. Self-parenting remains a schema error (422). New spans may reference a
missing parent. An identical retry is acknowledged without modifying history.
An ancestry check reads at most 8,193 distinct persisted ancestors, returning
413 when more than 8,192 are needed. The limit applies across the batch and can
also affect a single span with a very deep chain. Historical records are preserved.

Protocol 1 registration and events keep their existing payloads and idempotency. Protocol 2 batches are atomic; a successful 204 acknowledges every span. Validation errors are 422, mismatched immutable identities are 409, unknown project-owned agents are 404, revoked or expired credentials are 401, and size violations are 413. Senders can retry transient transport errors, HTTP 408, 429, 500, 502, 503 and 504 with bounded backoff. The default body limit is 1 MiB and the default batch limit is 256 items. New incompatible schemas require a new protocol version or independently negotiated capability.

A heartbeat reflects SDK runtime connectivity. Execution outcome measures callable behavior. Application health requires separate evidence. Declared dependencies and observed parent spans are independent. Delivery is best effort, and a lost acknowledgement can leave commitment unknown. An abrupt exit can lose unflushed in-memory data.


## Phase 3 optional diagnostic fields

A capable client also sends `X-DixGuard-Diagnostics: 1` on connection. When
the backend advertises `failure_details`, failed tool and LLM spans may carry
`failure` containing optional `http_status` (400–599), `origin` (`provider`,
`tool`, or `application`), `retryable` (boolean), and `validation_failed`
(boolean). Either successful or failed tool and LLM spans may include the
actual `retry_count` (0–32). An absent retry count means unavailable. Older
clients and servers keep the existing protocol 1 and protocol 2 shapes.
