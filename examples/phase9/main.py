"""Four independent LangGraph nodes. Only the application implements the repair."""

import argparse
import os
from contextlib import nullcontext
from importlib import import_module
from typing import Any, TypedDict
from uuid import uuid4

from dixguard import Contract, Handoff, Supervisor
from dixguard.adapters.langgraph import LangGraphAdapter


class State(TypedDict, total=False):
    document: str
    name: str
    city: str
    handoff: dict[str, list[str]]
    fact: str
    report: str


def run(mode: str, seconds: int) -> str:
    graph = import_module("langgraph.graph")
    repair = mode in {"automatic", "review", "timeout"}
    key = os.environ["DIXGUARD_RECOVERY_KEY"] if repair else None
    monitored = mode not in {"native", "fault"}
    with Supervisor(recovery_key=key, heartbeat_interval=1) if monitored else nullcontext() as sdk:
        adapter = LangGraphAdapter(sdk) if sdk else None

        def parse(state: State) -> State:
            name, _, _, city = state["document"].rstrip(".").split()
            return {"name": name, "city": city}

        def extract(state: State) -> State:
            return {
                "handoff": {"entities": [state["name"]]} if mode in {"healthy", "native"} else {}
            }

        def check(state: State) -> State:
            value = state["handoff"]

            def recompute(timeout: float) -> dict[str, list[str]]:
                print("Recomputing from parsed document within", round(timeout, 3), "s", flush=True)
                return {"entities": [state["name"]]}

            if adapter and (mode == "validate" or repair):
                contract = Contract(
                    "fact_input",
                    "1",
                    {"entities": list},
                    lambda v: v == {"entities": [state["name"]]},
                )
                value = adapter.semantic.handoff(
                    Handoff(contract, "entity_extractor", "fact_checker"),
                    value,
                    recompute=recompute if repair else None,
                    retry_safe=repair,
                    decision_seconds=seconds if mode in {"review", "timeout"} else 0,
                )
            return {"fact": value["entities"][0] + " — " + state["city"]}

        def report(state: State) -> State:
            return {"report": "Verified: " + state["fact"]}

        builder = graph.StateGraph(State)
        previous = graph.START
        for name, node in [
            ("Document Parser", parse),
            ("Entity Extractor", extract),
            ("Fact Checker", check),
            ("Report Generator", report),
        ]:
            function: Any = node
            if sdk and adapter:
                function = sdk.agent(
                    adapter.node(name, node),
                    name=name,
                    framework="langgraph",
                    dependencies=[] if previous == graph.START else [previous],
                )
            builder.add_node(name, function)
            builder.add_edge(previous, name)
            previous = name
        builder.add_edge(previous, graph.END)
        with sdk.workflow(str(uuid4())) if sdk else nullcontext():
            result = builder.compile().invoke({"document": "Ada lives in Paris."})
        return str(result["report"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "scenario",
        choices=[
            "native",
            "fault",
            "healthy",
            "monitor",
            "validate",
            "automatic",
            "review",
            "timeout",
        ],
    )
    parser.add_argument("--seconds", type=int, choices=range(1, 301), metavar="1-300")
    args = parser.parse_args()
    print(run(args.scenario, args.seconds or (5 if args.scenario == "timeout" else 180)))
