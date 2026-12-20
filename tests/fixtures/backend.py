"""In-memory mock API used only by tests and the local wheel verification."""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from typing import Any
from uuid import uuid4

import httpx


class MockBackend:
    def __init__(self) -> None:
        self.keys = {uuid4().hex: "project-one", uuid4().hex: "project-two"}
        self.agents: dict[str, dict[str, tuple[str, dict[str, Any]]]] = {
            project: {} for project in self.keys.values()
        }
        self.events: dict[str, dict[str, dict[str, Any]]] = {
            project: {} for project in self.keys.values()
        }
        self.requests: list[tuple[str, str, str]] = []
        self._lock = Lock()

    def handle(self, request: httpx.Request) -> httpx.Response:
        project = self.keys.get(request.headers.get("Authorization", "").removeprefix("Bearer "))
        if project is None or not request.headers.get("Authorization", "").startswith("Bearer "):
            return httpx.Response(401)
        path = request.url.path
        method = request.method
        with self._lock:
            self.requests.append((project, method, path))
            if (method, path) == ("GET", "/v1/connection"):
                return httpx.Response(200, json={"project_id": project})
            if (method, path) == ("POST", "/v1/agents"):
                return self._register(project, json.loads(request.content))
            if (method, path) == ("POST", "/v1/events"):
                return self._ingest(project, json.loads(request.content))
            return httpx.Response(404)

    def _register(self, project: str, data: dict[str, Any]) -> httpx.Response:
        name = data["name"]
        existing = self.agents[project].get(name)
        if existing is not None:
            agent_id, spec = existing
            if data != spec:
                return httpx.Response(409)
            return httpx.Response(200, json={"agent_id": agent_id})
        agent_id = str(uuid4())
        self.agents[project][name] = (agent_id, data)
        return httpx.Response(201, json={"agent_id": agent_id})

    def _ingest(self, project: str, data: dict[str, Any]) -> httpx.Response:
        agent_ids = {agent_id for agent_id, _ in self.agents[project].values()}
        events = data["events"]
        if any(event["agent_id"] not in agent_ids for event in events):
            return httpx.Response(403)
        for event in events:
            self.events[project].setdefault(event["event_id"], event)
        return httpx.Response(204)


@contextmanager
def serve_backend(backend: MockBackend) -> Iterator[str]:
    """Expose the in-memory backend on an ephemeral loopback port."""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            self._dispatch()

        def do_POST(self) -> None:
            self._dispatch()

        def _dispatch(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            request = httpx.Request(
                self.command,
                f"http://127.0.0.1{self.path}",
                headers=self.headers.items(),
                content=body,
            )
            response = backend.handle(request)
            self.send_response(response.status_code)
            for name, value in response.headers.items():
                if name != "content-length":
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(response.content)))
            self.end_headers()
            self.wfile.write(response.content)

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()
