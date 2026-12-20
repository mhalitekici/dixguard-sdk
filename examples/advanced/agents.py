"""Demo application functions with deterministic, simulated provider responses."""

import asyncio
from collections.abc import Sequence


def research(topic: str) -> str:
    return f"Research notes for {topic}"


async def retrieve(topic: str) -> str:
    await asyncio.sleep(0)
    return f"Retrieved reference for {topic}"


def report(notes: str, references: Sequence[str]) -> str:
    return f"{notes}: {len(references)} references"
