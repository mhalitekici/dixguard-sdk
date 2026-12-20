# DixGuard SDK HTTP contract

The SDK uses JSON over HTTP and sends an `Authorization: Bearer <api_key>`
header on each request. Presence of an API key determines neither its
validity nor its project. The server validates it and scopes every operation
to the associated project.

| Request | Successful response | Behavior |
| --- | --- | --- |
| `GET /v1/connection` | `200 {"project_id": "project-id"}` | Checks credentials and reports the authenticated project. |
| `POST /v1/agents` | `200` or `201` with `{"agent_id": "agent-id"}` | Registers the given specification. |
| `POST /v1/events` | `200` or `204` | Acknowledges the entire batch, including events already accepted. |

The agent specification has a required `name`, nullable `framework` and
`description`, a JSON object `metadata`, and an array `dependencies` of
agent names in the same project. Dependency names describe relationships and
never trigger execution. The server assigns and returns the same agent ID
for an identical specification under a given project and name. An existing
name with a different specification returns `409`. The client sends no
project ID in either POST.

The event request contains an `events` array. Each event contains
`event_id` (UUID), `type`, `agent_id`, and `metadata` (the registered
metadata snapshot). Registration events also contain `timestamp`. Execution
events contain an `execution_id` (UUID), optional `workflow_id`,
`started_at`, and `status`. Terminal events add `ended_at` and
`duration_ms`. Failed and cancelled events add the unqualified
`exception_type`. Timestamps use ISO 8601 UTC. Duration is measured on a
monotonic clock.

| Event type | Status |
| --- | --- |
| `agent.registered` | omitted |
| `execution.started` | `running` |
| `execution.completed` | `completed` |
| `execution.failed` | `failed` |
| `execution.cancelled` | `cancelled` |

The server validates agent ownership and deduplicates by authenticated project
and event ID. The SDK resends the same IDs on retries. One execution may
contribute only one event to a delivered batch, and events from concurrent
executions can interleave. A receiver must tolerate missing start events or
terminal events. A completed execution records a normal Python return.

`401` and `403` indicate rejected credentials or insufficient permissions.
Other non-success responses are errors. Event ingestion may be retried after
transport failures or HTTP `408`, `429`, `500`, `502`, `503`, or
`504`. A successful ingestion response acknowledges every event in the
batch. The SDK does not parse a per-event response.
