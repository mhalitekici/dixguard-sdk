"""Wrap application callables at startup using environment-configured credentials."""

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

from dixguard import Supervisor, TraceContext

from . import agents


def instrument(sdk: Supervisor) -> Callable[[bool], Coroutine[Any, Any, str]]:
    research = sdk.agent(agents.research)
    retrieve = sdk.agent(agents.retrieve, dependencies=["research"])

    @sdk.agent(dependencies=["research", "retrieve"])
    async def report_agent(fail: bool) -> str:
        notes = research("distributed systems")
        parent = sdk.trace_context()

        async def retrieve_in_context(topic: str) -> str:
            # This round trip demonstrates the boundary used between cooperating services.
            if parent is None:
                return await retrieve(topic)
            propagated = TraceContext.from_traceparent(parent.to_traceparent())
            with sdk.continue_trace(propagated):
                return await retrieve(topic)

        with sdk.tool("reference-search"):
            references = await asyncio.gather(
                retrieve_in_context("PostgreSQL"), retrieve_in_context("tracing")
            )
        with sdk.llm("simulated", "demo-model") as call:
            if fail:
                call.set_error_code("DEMO_TIMEOUT")
                raise TimeoutError("simulated provider timeout")
            # Usage here stands in for metadata explicitly reported by a real provider.
            call.set_usage(input_tokens=12, output_tokens=7, total_tokens=19, finish_reason="stop")
            return agents.report(notes, references)

    return report_agent
