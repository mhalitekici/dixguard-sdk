import asyncio
import inspect
import json
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from functools import partial
from types import MappingProxyType
from typing import Any

import httpx
import pytest

from dixguard import JSONValue, RegistrationError, Supervisor

from ..fixtures.backend import MockBackend, serve_backend


def test_sync_call_signature_and_privacy(
    backend: MockBackend, caplog: pytest.LogCaptureFixture
) -> None:
    key = next(iter(backend.keys))
    result = object()
    error = ValueError("private-error-description")
    calls = []

    def run(prompt: str, /, *, should_fail: bool = False) -> object:
        """Public function documentation."""
        calls.append(prompt)
        if should_fail:
            raise error
        return result

    metadata: dict[str, JSONValue] = {"role": "research"}
    caplog.set_level(logging.DEBUG)
    with serve_backend(backend) as url, Supervisor(key, url) as sdk:
        wrapped = sdk.agent(
            run, name="research", framework="custom", metadata=MappingProxyType(metadata)
        )
        metadata["role"] = "changed"
        assert not calls
        assert inspect.signature(wrapped) == inspect.signature(run)
        assert wrapped.__name__ == run.__name__
        assert wrapped.__doc__ == run.__doc__
        assert run("private-unwrapped-input") is result
        assert wrapped("private-prompt") is result
        with pytest.raises(ValueError) as caught:
            wrapped("private-second-prompt", should_fail=True)
        assert caught.value is error
        assert calls == ["private-unwrapped-input", "private-prompt", "private-second-prompt"]
        assert sdk.flush()
        assert sdk.telemetry_stats.delivered == 5
    project = backend.keys[key]
    events = list(backend.events[project].values())
    assert [event["type"] for event in events] == [
        "agent.registered",
        "execution.started",
        "execution.completed",
        "execution.started",
        "execution.failed",
    ]
    assert all(event["metadata"] == {"role": "research"} for event in events)
    assert all(event["agent_id"] == backend.agents[project]["research"][0] for event in events)
    assert len({event["event_id"] for event in events}) == 5
    _, first, completed, second, failed = events
    assert first["execution_id"] == completed["execution_id"]
    assert second["execution_id"] == failed["execution_id"] != first["execution_id"]
    assert first["status"] == "running"
    assert completed["status"] == "completed"
    assert failed["status"] == "failed"
    assert "exception_type" not in completed
    assert failed["exception_type"] == "ValueError"
    assert completed["duration_ms"] >= 0
    assert datetime.fromisoformat(completed["ended_at"]).utcoffset() is not None
    assert completed["started_at"] == first["started_at"]
    payload = json.dumps(events) + caplog.text
    assert "private-" not in payload
    assert key not in payload
    assert "semantically_healthy" not in payload


def test_async_concurrency_cancellation_and_context(backend: MockBackend) -> None:
    key = next(iter(backend.keys))
    with Supervisor(
        key, "https://dixguard.example", transport=httpx.MockTransport(backend.handle)
    ) as sdk:

        async def exercise() -> None:
            ready = asyncio.Event()
            release = asyncio.Event()
            error = RuntimeError("private async failure")

            async def async_agent(value: int) -> int:
                if value < 0:
                    raise error
                if value == 0:
                    ready.set()
                    await release.wait()
                await asyncio.sleep(0)
                return value * 2

            wrapped = sdk.agent(name="async-agent")(async_agent)

            async def run(value: int) -> int:
                with sdk.workflow(f"flow-{value}"):
                    return await wrapped(value)

            assert inspect.iscoroutinefunction(wrapped)
            coroutine = wrapped(4)
            assert inspect.iscoroutine(coroutine)
            assert sdk.telemetry_stats.accepted == 1
            coroutine.close()
            waiting = asyncio.create_task(run(0))
            await asyncio.wait_for(ready.wait(), timeout=3)
            assert tuple(await asyncio.gather(run(1), run(2))) == (2, 4)
            ready.clear()
            unwrapped = asyncio.create_task(async_agent(0))
            await asyncio.wait_for(ready.wait(), timeout=3)
            unwrapped.cancel("private cancellation reason")
            with pytest.raises(asyncio.CancelledError) as baseline:
                await unwrapped
            waiting.cancel("private cancellation reason")
            with pytest.raises(asyncio.CancelledError) as actual:
                await waiting
            assert actual.value.args == baseline.value.args
            assert waiting.cancelled()
            with sdk.workflow("parent"):
                with pytest.raises(RuntimeError) as caught:
                    await run(-1)
                assert caught.value is error
                assert await wrapped(8) == 16
            assert await wrapped(9) == 18
            with pytest.raises(ValueError):
                with sdk.workflow(" "):
                    pytest.fail("Blank workflow accepted")

        asyncio.run(exercise())
        assert sdk.flush()
        events = list(backend.events[sdk.project_id].values())[1:]
    by_id: dict[str, list[dict[str, Any]]] = {}
    for event in events:
        by_id.setdefault(event["execution_id"], []).append(event)
    assert len(by_id) == 6
    statuses = {}
    for pair in by_id.values():
        start, terminal = pair
        workflow = start.get("workflow_id")
        assert workflow == terminal.get("workflow_id")
        assert start["type"] == "execution.started"
        statuses[workflow] = terminal["status"]
        if workflow == "flow-0":
            assert terminal["exception_type"] == "CancelledError"
            assert terminal["type"] == "execution.cancelled"
        if workflow == "flow--1":
            assert terminal["exception_type"] == "RuntimeError"
    assert statuses == {
        "flow-0": "cancelled",
        "flow-1": "completed",
        "flow-2": "completed",
        "flow--1": "failed",
        "parent": "completed",
        None: "completed",
    }
    assert "private" not in json.dumps(events)


def test_callable_objects_and_concurrent_sync_execution(backend: MockBackend) -> None:
    class AsyncAgent:
        async def __call__(self, value: int, step: int = 0) -> int:
            return value + step

    key = next(iter(backend.keys))
    with Supervisor(
        key, "https://dixguard.example", transport=httpx.MockTransport(backend.handle)
    ) as sdk:
        with pytest.raises(RegistrationError, match="without __name__"):
            sdk.agent(AsyncAgent())

        wrapped_async = sdk.agent(partial(AsyncAgent(), step=4), name="callable-instance")
        assert inspect.iscoroutinefunction(wrapped_async)
        assert asyncio.run(wrapped_async(8)) == 12

        @sdk.agent
        def square(value: int) -> int:
            return value * value

        with ThreadPoolExecutor(5) as pool:
            assert list(pool.map(square, range(16))) == [i * i for i in range(16)]
        assert sdk.flush()
        events = list(backend.events[sdk.project_id].values())
    assert len(events) == 36
    assert (
        len({event["execution_id"] for event in events if event["type"] == "execution.started"})
        == 17
    )


def test_project_isolation_over_http(backend: MockBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("no_proxy", "")
    first, second = backend.keys
    with serve_backend(backend) as url:
        with Supervisor(first, url) as left, Supervisor(second, url) as right:
            left.agent(lambda: "left", name="shared")()
            right.agent(lambda: "right", name="shared")()
            assert left.flush()
            assert right.flush()
            left_event = next(iter(backend.events[left.project_id].values()))
            right_event = next(iter(backend.events[right.project_id].values()))
            assert left_event["agent_id"] != right_event["agent_id"]
            payload = {"events": [right_event, left_event]}
            with httpx.Client(
                base_url=url, headers={"Authorization": f"Bearer {second}"}, trust_env=False
            ) as client:
                assert client.post("/v1/events", json=payload).status_code == 403
            assert (
                len(backend.events[left.project_id]) == len(backend.events[right.project_id]) == 3
            )
