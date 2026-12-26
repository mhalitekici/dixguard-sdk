> [Phase 9 private candidate and CLI quickstart](docs/phase-9.md). Public 0.8.1 does not include these commands.

# DixGuard Python SDK

DixGuard is a Python SDK for the self-hosted DixGuard platform. The SDK
registers explicitly selected Python callables
with an authenticated API and reports execution timings, completion,
failures, and cancellations.

The SDK supports synchronous functions, coroutine functions, callable
objects, replica heartbeats, distributed traces, and application-defined
semantic contracts. Its optional recovery client runs an explicit callback
after claiming a live authorized action.

## Current limitations

- **Startup requires a reachable backend.** `Supervisor()` validates the
  connection synchronously and raises `ConnectionValidationError` on a
  connection failure or timeout. Registration also requires a live backend.
  Applications that must start during an outage need to handle these errors
  and decide whether to run their original callables without telemetry.
- **Telemetry lives in memory.** Pending events can be lost when the process
  exits or crashes. There is no disk-backed queue or replay after restart.
- **Advanced features are negotiated at startup.** Protocol 1 servers preserve
  legacy execution reporting. Check `capabilities` and `heartbeat_stats` after
  connecting. Explicit LLM and tool spans count as dropped when unsupported.
- **Execution telemetry reports technical outcomes.** A normally returned
  result can still be incorrect. [Semantic contracts](docs/semantic.md)
  check the specific requirements the application declares.

## Installation

Requires Python 3.10 or later. Install the SDK from PyPI.

```bash
python -m pip install dixguard
```

For the Phase 8.1 release, pin `dixguard==0.8.1` for reproducibility. The
optional LangChain and LangGraph extras can be installed with
`python -m pip install "dixguard[langchain,langgraph]==0.8.1"`.
The SDK requires a compatible, reachable DixGuard backend.

The Phase 7 platform can receive drop, delivery-failure and pending queue
counters with negotiated heartbeats. `Supervisor.telemetry_stats` remains
available locally, including when the backend is unreachable.

`Supervisor.telemetry_delivery_stats` separates failures with evidence of
non-delivery from outcomes that lack a reliable acknowledgement. It also
reports items acknowledged after a retry and queue overflow.
Retries retain the original event and span identities. By default, the
background worker gives a batch four attempts with bounded jittered waits.
`flush()` reports whether accepted items settled within the caller's budget.
Check the delivery counters for acknowledgements.

## Configuration

Set `DIXGUARD_API_KEY` to an API key issued by the DixGuard backend and
`DIXGUARD_BASE_URL` to the backend origin, such as
`https://dixguard.example`. `Supervisor()` reads these variables directly
from the environment. The `.env.example` file lists the variable names.
Explicit constructor values take precedence. Construction validates the
connection synchronously. `validate_connection()` can repeat the check.

The client uses HTTPS for remote connections and accepts HTTP for
`localhost`, `127.0.0.1`, and `::1`. It verifies HTTPS certificates,
disables environment-configured proxies, and does not follow redirects.
Set `timeout=` to change the HTTP connect, read, write, and pool timeouts
from five seconds per phase. API keys are sent only as Bearer credentials
to the configured origin.

## Register agents in `sh.py`

```python
from dixguard import Supervisor
from agents import report_agent, research_agent, retrieval_agent


with Supervisor() as supervisor:
    research = supervisor.agent(research_agent, name="research")
    retrieval = supervisor.agent(retrieval_agent, name="retrieval", dependencies=["research"])
    report = supervisor.agent(report_agent, name="report", dependencies=["retrieval"])

    with supervisor.workflow("report-42"):
        result = report(retrieval(research("Python")))
```

Call the wrappers returned by `supervisor.agent()` to produce execution
telemetry. Registration never calls the original function, and calling
the original directly produces no execution telemetry. Repeating a
registration with the same callable, name, and configuration on one
supervisor returns the same wrapper. A different callable or configuration
under the same local name raises `AgentConflictError`. The backend handles
idempotency across supervisors and associates agents with the authenticated
project. `framework`, `description`, `metadata`, and `dependencies` are
optional declarations. Dependency names do not invoke agents.

## Decorators and async agents

```python
import asyncio

from dixguard import Supervisor

with Supervisor() as supervisor:

    @supervisor.agent(name="retrieve", metadata={"component": "search"})
    async def retrieve(topic: str) -> str:
        await asyncio.sleep(0)
        return f"Notes on {topic}"

    async def main() -> str:
        with supervisor.workflow("search-42"):
            return await retrieve("asyncio")

    print(asyncio.run(main()))
```

Use `@supervisor.agent` to use the function's name, or supply `name=`
explicitly. A workflow ID follows the current execution context, including
async tasks that inherit it. Set it in each independently started thread
that needs it. Construct the supervisor and register agents during startup,
before serving async requests. The calls to construct, register, flush,
and close are synchronous. For generators, async generators, and synchronous
callables that return awaitables, a wrapper observes the call that creates
the returned object. Subsequent iteration or awaiting that object is outside
that call's execution.

## Heartbeats and tracing

`Supervisor(heartbeat_interval=15, app_version="2.0", environment="staging")`
creates a runtime UUID and starts a dedicated heartbeat worker when supported.
Set `heartbeat_interval=None` to disable heartbeats. Configure the interval
below the server stale threshold. Construct a supervisor in each process after
forking. Call `close()` and check `heartbeat_stats.stop_acknowledged` to confirm
graceful stop. A running supervisor retries heartbeats on subsequent intervals.

Within a workflow, use `with supervisor.llm(provider, model) as call:` and
`with supervisor.tool(tool_name):` around existing calls. Call
`call.set_usage(...)` only with explicitly available provider metadata.
Use `trace_context().to_traceparent()` at an outbound boundary and
`continue_trace(TraceContext.from_traceparent(value))` in the receiver. Pass
only trusted context across process boundaries. Workflow contexts inherit an
active trace by default, and `new_trace=True` starts an independent root.
The [company example](examples/advanced/README.md) runs without paid services.

## Delivery and errors

- Configuration, authentication, connection validation, and registration
  raise typed `DixGuardError` subclasses. Agent errors are propagated to the
  caller, including cancellation.
- Telemetry uses an in-memory queue that holds up to `queue_capacity`
  outstanding events, including the batch being sent (default 1,024). It
  drops new events when full. A batch sends when it reaches `batch_size`
  (default 32, capped by capacity), the oldest queued event reaches
  `flush_interval` (default 0.5 seconds), or a flush or close requests delivery.
- Transient failures retry up to `max_attempts` total attempts (default
  three, configurable from one to ten). Retries use exponential backoff with
  jitter starting at `retry_backoff` (default 0.1 seconds), capped at five
  seconds between attempts. Retries reuse event IDs for backend
  deduplication. Delivery is best effort. A batch can be undelivered after
  retries or a permanent rejection, and process termination can lose
  in-memory events. A lost acknowledgement can also leave acceptance
  unknown to the SDK.
- `flush(timeout=...)` waits for events already accepted to settle as
  delivered or undelivered. `close(timeout=...)` stops acceptance and waits
  for its background workers and HTTP clients to close. An injected HTTP
  transport stays open until both clients have finished using it. Both calls
  return `False` on a wait
  timeout and use `shutdown_timeout` (default five seconds) when omitted.
  Close waits for any in-progress connection check or registration before
  starting its worker wait. A timed-out close leaves the background drain
  running while the process lives. Stop scheduling agent calls and wait for
  active calls before closing when their terminal events matter. Previously
  returned wrappers still run after close and their events count as dropped.
- The context manager initiates close at exit. Use `telemetry_stats` to
  inspect `accepted` (queued), `delivered` (acknowledged), `dropped`, `undelivered`, and `pending`.
  A successful flush or close reports completion of the wait. Check loss
  counters separately for delivery outcomes.
- `heartbeat_stats.stop_acknowledged` records a terminal heartbeat that
  received the protocol's HTTP 204 response. A shutdown timeout leaves the
  workers to finish in the background while the process lives. Repeated calls
  to `close()` wait for that same shutdown. A caller timeout can expire
  while the worker is in network I/O or backoff. Keep the process alive
  and call `close()` again with a fresh budget if shutdown must complete.

## Privacy

Execution events contain identifiers, timestamps, monotonic durations,
statuses, exception type names, and the configured metadata snapshot.
The SDK does not collect arguments, prompts, tool inputs, outputs, or
exception messages. Keep secrets and personal data out of agent names,
descriptions, metadata, and workflow IDs. Control errors omit backend
response bodies and network exception details.

## Development

```bash
python -m venv .venv
# Activate .venv with your shell's activation script.
python -m pip install -e ".[dev]"
python -m ruff check .
python -m ruff format --check .
python -m mypy
python -m pytest
python scripts/build_candidate.py --ref HEAD --outdir dist/candidate
python -m twine check --strict dist/candidate/*.whl dist/candidate/*.tar.gz
```

The candidate builder archives the selected commit and uses its timestamp
as `SOURCE_DATE_EPOCH`. Keep `manifest.json` with the wheel and source
distribution to verify their SHA-256 digests and identify their source commit.
The manifest records the build environment. Wheel ZIP metadata can vary by
platform, so verify packages against the manifest from their own build. SDK
CI stores the Linux candidate bundle under the tested commit SHA.

The earlier Phase 2 audit candidate and the initial Phase 3 candidate both
used `0.2.0`. Use the source commit and hashes to identify those preserved
builds.

| Candidate | Source commit | Wheel SHA-256 | Source SHA-256 |
| --- | --- | --- | --- |
| Phase 2 audit | `cdfbde17b0b4f8cdfaafa3de53eed36598bc0ebc` | `581bf42efeb1c4cb20f1afb4c2c1b98c31d5709df0009f40bd81c11f8fcd47c5` | `d7d7bfe7c07a6818cba4f617393338c03c8645210bb12e3151ae103318a62f94` |
| Initial Phase 3 | `c53111e4a8aff58395f40357994510e941cc6e17` | `33d196ef54208fae5f6c92d0a8db66d4ff2b1208036e7aabf547c5e51ce0c867` | `63f6e2ef60463b3b1bf8350899d8e9b95626d1f4d2a5f3e8c576bcb0c3edee3e` |

The tests include a loopback HTTP server and deterministic mock transports.
The installation check in `tests/verify_wheel.py` drives all three examples
against the loopback server and checks the exact event counts. Run
`python -m tests.verify_wheel <path-to-clean-venv-python>` after installing
the built wheel and its HTTPX dependency in that environment.

The [protocol 2 contract](docs/telemetry-protocol-v2.md) describes negotiation and advanced payloads. The [legacy HTTP contract](docs/api-contract.md) describes execution ingestion. See [inline recovery](docs/recovery.md) and [framework adapters](docs/integrations.md) for optional Phase 5 features.
Configuration, registration, execution context, instrumentation, and
delivery live in separate modules. Future LangGraph, CrewAI, OpenAI Agents
SDK, and custom adapters can integrate at the wrapping and context
boundaries. OpenTelemetry export and authorized recovery policies remain
future work.

## License

Copyright 2026 Mehmet Halit Ekici. [MIT license](LICENSE)

## Optional Phase 3 diagnosis

The Phase 3 branch can negotiate the `failure_details` capability with the
platform. Inside an explicit `sdk.llm()` or `sdk.tool()` block, call
`span.set_failure_details(http_status=429, origin="provider", retryable=True)`
with observed data before raising the original exception. Call
`span.set_retry_count(count)` only when the count is observed. These methods
return `False` for invalid input or an older server. Failure evidence is emitted
only when the span has failed. HTTP responses, prompts, tool bodies and
exception messages are outside the diagnostic metadata.
