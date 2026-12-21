"""Run repository examples with a separately installed distribution."""

import os
import subprocess
import sys
from collections import Counter
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from .fixtures.backend import MockBackend, serve_backend


def verify(python: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    backend = MockBackend()
    key = next(iter(backend.keys))
    project = backend.keys[key]
    with TemporaryDirectory() as working_dir, serve_backend(backend) as url:
        env = os.environ.copy()
        env.pop("PYTHONPATH", None)
        env.update(DIXGUARD_BASE_URL=url, DIXGUARD_API_KEY=key)
        command = [
            str(python),
            "-I",
            "-c",
            (
                "import importlib.metadata, pathlib, runpy, sys, dixguard; "
                "assert sys.prefix != sys.base_prefix, 'Use a virtual environment interpreter'; "
                "assert importlib.metadata.version('dixguard') == sys.argv[3]; "
                "assert pathlib.Path(dixguard.__file__).is_relative_to(sys.prefix); "
                "import dixguard.adapters.langchain, dixguard.adapters.langgraph; "
                "import dixguard.adapters.openai; "
                "assert {'langchain_core', 'langgraph', 'openai'}.isdisjoint(sys.modules); "
                "sys.path.append(sys.argv[1]); "
                "runpy.run_module(sys.argv[2], run_name='__main__')"
            ),
            str(root),
        ]
        for module, expected in (
            ("examples.basic.sh", "Local preview"),
            ("examples.async_agents.main", "Note about asyncio"),
            ("examples.failure_demo.main", "Application handled LookupError"),
        ):
            result = subprocess.run(
                [*command, module, version("dixguard")],
                cwd=working_dir,
                env=env,
                check=True,
                capture_output=True,
                text=True,
                timeout=20,
            )
            assert expected in result.stdout, result.stdout
            print(result.stdout.strip())

    agents = backend.agents[project]
    expected_events = {
        "research": Counter(
            {"agent.registered": 1, "execution.started": 1, "execution.completed": 1}
        ),
        "retrieval": Counter(
            {"agent.registered": 1, "execution.started": 1, "execution.completed": 1}
        ),
        "report": Counter(
            {"agent.registered": 1, "execution.started": 1, "execution.completed": 1}
        ),
        "fetch_note": Counter(
            {"agent.registered": 1, "execution.started": 2, "execution.completed": 2}
        ),
        "load_record": Counter(
            {"agent.registered": 1, "execution.started": 1, "execution.failed": 1}
        ),
    }
    assert set(agents) == set(expected_events)
    names = {agent_id: name for name, (agent_id, _) in agents.items()}
    actual_events: dict[str, Counter[str]] = {name: Counter() for name in agents}
    for event in backend.events[project].values():
        actual_events[names[event["agent_id"]]][event["type"]] += 1
        if event["type"] == "execution.failed":
            assert event["exception_type"] == "LookupError"
    assert actual_events == expected_events
    print(f"Mock backend verified {len(backend.events[project])} events for {len(agents)} agents.")


if __name__ == "__main__":
    # Keep the executable inside its virtual environment when it is a symlink.
    verify(Path(sys.argv[1]).absolute())
