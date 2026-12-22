import asyncio
import json
from typing import Any, TypedDict

import httpx
import pytest

from dixguard import RecoveryOptions
from dixguard.adapters.base import Adapter
from dixguard.adapters.langchain import LangChainAdapter
from dixguard.adapters.langgraph import LangGraphAdapter
from dixguard.adapters.openai import OpenAIAdapter
from tests.integration.test_advanced import Backend


def spans(backend: Backend) -> list[dict[str, Any]]:
    return [
        span for path, body in backend.captured if path == "/v2/spans" for span in body["spans"]
    ]


@pytest.mark.parametrize("name", ["invalid\nlabel", "model/label", "x" * 65])
def test_invalid_operation_ids_are_only_sanitized_for_telemetry(name: str) -> None:
    with Backend().supervisor(interval=None) as sdk:
        adapter = Adapter(sdk)
        options = RecoveryOptions(retry_safe=True)

        def primary(_: float) -> str:
            return "called"

        async def primary_async(timeout: float) -> str:
            return primary(timeout)

        assert adapter.operation(name, primary) == "called"
        with pytest.raises(ValueError, match="Invalid recovery operation ID"):
            adapter.operation(name, primary, recovery=options)
        with pytest.raises(ValueError, match="Invalid recovery operation ID"):
            asyncio.run(adapter.operation_async(name, primary_async, recovery=options))


def test_langchain_native_chain_and_tokens() -> None:
    runnable = pytest.importorskip("langchain_core.runnables")
    messages = pytest.importorskip("langchain_core.messages")
    mock = Backend()
    with mock.supervisor(interval=None) as sdk:
        adapter = LangChainAdapter(sdk)
        leaf = adapter.wrap(
            runnable.RunnableLambda(
                lambda value: messages.AIMessage(
                    content=value,
                    usage_metadata={"input_tokens": 2, "output_tokens": 1, "total_tokens": 3},
                )
            ),
            name="model",
            kind="llm",
            provider="simulated",
            model="known",
        )
        # A separate tool Runnable in a composed chain exercises framework config propagation.
        tool = adapter.wrap(
            runnable.RunnableLambda(lambda value: value["result"]), name="tool", kind="tool"
        )
        chain = adapter.wrap(
            runnable.RunnableLambda(lambda value: {"result": value}) | tool | leaf, name="chain"
        )
        assert chain.invoke("sensitive prompt").content == "sensitive prompt"
        assert (
            asyncio.run(chain.ainvoke("sensitive async prompt")).content == "sensitive async prompt"
        )
        assert sdk.flush(3)
    records = spans(mock)
    assert len(records) == 6 and "sensitive" not in repr(records)
    parents = {item["span_id"]: item for item in records}
    for leaf_span in (item for item in records if item["kind"] == "llm"):
        assert leaf_span["total_tokens"] == 3
        assert parents[leaf_span["parent_span_id"]]["kind"] == "workflow"


def test_langgraph_nodes_async_and_native_interrupt() -> None:
    graph = pytest.importorskip("langgraph.graph")
    types = pytest.importorskip("langgraph.types")
    checkpointer = pytest.importorskip("langgraph.checkpoint.memory")
    mock = Backend()

    class State(TypedDict):
        value: int

    with mock.supervisor(interval=None) as sdk:
        adapter = LangGraphAdapter(sdk)

        def first(state: State) -> State:
            return {"value": state["value"] + 1}

        async def second(state: State) -> State:
            return {"value": state["value"] * 2}

        def pause(state: State) -> State:
            return {"value": types.interrupt(state["value"])}

        builder = graph.StateGraph(State)
        builder.add_node("first", adapter.node("first", first))
        builder.add_node("second", adapter.node("second", second))
        builder.add_edge(graph.START, "first")
        builder.add_edge("first", "second")
        builder.add_edge("second", graph.END)
        assert asyncio.run(adapter.ainvoke(builder.compile(), {"value": 2}, name="graph")) == {
            "value": 6
        }
        paused = graph.StateGraph(State).add_node("pause", adapter.node("pause", pause))
        paused.add_edge(graph.START, "pause")
        paused.add_edge("pause", graph.END)
        compiled = paused.compile(checkpointer=checkpointer.InMemorySaver())
        config = {"configurable": {"thread_id": "test-thread"}}
        assert adapter.invoke(compiled, {"value": 3}, name="checkpointed", config=config)[
            "__interrupt__"
        ]
        resumed = adapter.invoke(
            compiled, types.Command(resume=7), name="checkpointed", config=config
        )
        assert resumed == {"value": 7}
        assert sdk.flush(3)
    records = spans(mock)
    assert {item["tool_name"] for item in records if item["status"] == "cancelled"} == {
        "pause",
        "checkpointed",
    }
    assert all(item["status"] != "failed" for item in records)


def test_openai_mocked_http_native_retry_owner_and_privacy() -> None:
    provider = pytest.importorskip("openai")
    mock = Backend()
    mock.diagnostics = True
    requests = []

    def unavailable(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(429, json={"error": {"message": "sensitive provider message"}})

    http = httpx.Client(transport=httpx.MockTransport(unavailable))
    with provider.OpenAI(
        api_key="sensitive-provider-key", http_client=http, max_retries=5
    ) as client:
        with mock.supervisor(interval=None) as sdk:
            adapter = OpenAIAdapter(sdk, client)
            with pytest.raises(provider.RateLimitError):
                adapter.chat(
                    model="sample",
                    messages=[{"role": "user", "content": "sensitive prompt"}],
                    recovery=RecoveryOptions(retry_safe=True),
                )
            with pytest.raises(ValueError):
                adapter.chat(model="sample", messages=[], stream=True)
            assert sdk.flush(3)
    assert len(requests) == 1
    assert spans(mock)[0]["failure"]["http_status"] == 429
    assert "sensitive" not in json.dumps(mock.captured)


def test_openai_async_usage_and_response_shape() -> None:
    provider = pytest.importorskip("openai")
    mock = Backend()

    async def transport(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "test",
                "object": "chat.completion",
                "created": 0,
                "model": "sample",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "sensitive result"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
            },
        )

    async def run() -> None:
        http = httpx.AsyncClient(transport=httpx.MockTransport(transport))
        async with provider.AsyncOpenAI(
            api_key="sensitive-provider-key", http_client=http
        ) as client:
            with mock.supervisor(interval=None) as sdk:
                adapter = OpenAIAdapter(sdk, client)
                result = await adapter.achat(
                    model="sample", messages=[], recovery=RecoveryOptions(retry_safe=True)
                )
                assert result.choices[0].message.content == "sensitive result"
                assert sdk.flush(3)

    asyncio.run(run())
    assert spans(mock)[0]["total_tokens"] == 7
    assert "sensitive" not in json.dumps(mock.captured)
