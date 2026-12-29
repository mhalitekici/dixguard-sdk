# DixGuard Python SDK

DixGuard is a Python SDK for monitoring AI-agent workflows, tracing execution,
and validating agent handoffs.

## Latest published release: 0.8.1

**[PyPI package](https://pypi.org/project/dixguard/0.8.1/) · [Release documentation and source](https://github.com/mhalitekici/dixguard-sdk/blob/455ee4540260bf5998b998f9ace1ebfc073460e8/README.md)**

```bash
python -m pip install dixguard==0.8.1
```

The published SDK supports sync and async Python callables, replica heartbeats,
distributed traces, application-defined semantic contracts, and optional
policy-authorized recovery callbacks. Python 3.10+ and a compatible, reachable
DixGuard backend are required. The SDK alone does not provide the backend or
dashboard.

> [!NOTE]
> The `main` branch contains the earlier 0.1.1 SDK baseline. The sections
> below document that source snapshot, not the current published package.
> For 0.8.1 usage and configuration, follow the release documentation above.

## Legacy SDK baseline (0.1.1)

DixGuard is an early-stage Python SDK for a planned AI agent monitoring and
self-healing platform. The SDK registers explicitly selected Python callables
with an authenticated API and reports execution timings, completion,
failures, and cancellations.

Version 0.1.1 supports synchronous functions, coroutine functions, and Python
callable objects. The examples and integration tests use a test-only mock
backend. The production service, dashboard, and self-healing capabilities
are planned.

## Limitations of the 0.1.1 baseline

- **Startup requires a reachable backend.** `Supervisor()` validates the
  connection synchronously and raises `ConnectionValidationError` on a
  connection failure or timeout. Registration also requires a live backend.
  Applications that must start during an outage need to handle these errors
  and decide whether to run their original callables without telemetry.
- **Telemetry lives in memory.** Pending events can be lost when the process
  exits or crashes. There is no disk-backed queue or replay after restart.
- **Telemetry is driven by calls.** The SDK sends no heartbeats, so silence
  cannot distinguish an idle agent from an unavailable one.
- **Execution telemetry reports technical outcomes.** A normally returned
  result can still be incorrect. The SDK does not evaluate results or detect
  semantic anomalies.

## Installation from main (0.1.1)

Requires Python 3.10 or later. Install from this repository or from a locally
built wheel.

```bash
python -m pip install .
python -m pip install dist/dixguard-0.1.1-py3-none-any.whl
```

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
  for the worker and its HTTP client to close. Both return `False` on a wait
  timeout and use `shutdown_timeout` (default five seconds) when omitted.
  Close waits for any in-progress connection check or registration before
  starting its worker wait. A timed-out close leaves the background drain
  running while the process lives. Stop scheduling agent calls and wait for
  active calls before closing when their terminal events matter. Previously
  returned wrappers still run after close and their events count as dropped.
- The context manager initiates close at exit. Use `telemetry_stats` to
  inspect `accepted`, `delivered`, `dropped`, `undelivered`, and `pending`.
  A successful flush or close reports completion of the wait. Check loss
  counters separately for delivery outcomes.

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
python -m build
python -m twine check --strict dist/*
```

The tests include a loopback HTTP server and deterministic mock transports.
The installation check in `tests/verify_wheel.py` drives all three examples
against the loopback server and checks the exact event counts. Run
`python -m tests.verify_wheel <path-to-clean-venv-python>` after installing
the built wheel and its HTTPX dependency in that environment.

The [HTTP contract](docs/api-contract.md) specifies payloads and idempotency.
Configuration, registration, execution context, instrumentation, and
delivery live in separate modules. Future LangGraph, CrewAI, OpenAI Agents
SDK, and custom adapters can integrate at the wrapping and context
boundaries. OpenTelemetry export and authorized recovery policies remain
future work.

## License

Copyright 2026 Mehmet Halit Ekici. [MIT license](LICENSE)
