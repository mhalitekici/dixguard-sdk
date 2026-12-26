"""Explicit setup and read-only connection checks. Never auto-load a repository origin."""

import argparse
import getpass
import json
import os
import re
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

import httpx

from . import AuthenticationError, DixGuardError, Supervisor
from .config import _origin

FRAMEWORKS = ("python", "langgraph", "langchain", "openai")
CONFIG = Path("dixguard.json")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dixguard")
    parser.add_argument("--version", action="version", version=version("dixguard"))
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init", help="Save nonsecret project settings")
    init.add_argument("--framework", choices=FRAMEWORKS)
    init.add_argument("--non-interactive", action="store_true")
    init.add_argument("--overwrite", action="store_true")
    init.add_argument("--check-key", action="store_true", help="Prompt privately and verify once")
    doctor = sub.add_parser("doctor", help="Check installed integrations and server access")
    demo = sub.add_parser("demo", help="Send one deterministic monitored execution")
    demo.add_argument("--recovery-guide", action="store_true")
    for command in (init, doctor, demo):
        command.add_argument("--base-url")
        command.add_argument("--project", help="Require this project UUID")
        if command is not init:
            command.add_argument(
                "--use-config", action="store_true", help="Trust local dixguard.json"
            )
    args = parser.parse_args(argv)
    try:
        if args.command == "demo" and args.recovery_guide:
            print(
                "Run examples/phase9/main.py monitor, then configure the Fact Checker policy "
                "and separate agent credential. See docs/phase-9.md."
            )
            return 0
        data = {}
        if args.command != "init" and args.use_config:
            data = json.loads(CONFIG.read_text(encoding="utf8"))
            if not isinstance(data, dict):
                return 2
        url = args.base_url or os.getenv("DIXGUARD_BASE_URL") or data.get("base_url")
        project = args.project or data.get("project")
        key = None
        if args.command == "init":
            interactive = not args.non_interactive
            if interactive and not args.base_url:
                url = (
                    input(f"Backend origin [{url or 'http://127.0.0.1:8000'}]: ")
                    or url
                    or "http://127.0.0.1:8000"
                )
            framework = (
                args.framework
                or (
                    input("Framework (python/langgraph/langchain/openai) [python]: ")
                    if interactive
                    else ""
                )
                or "python"
            )
            if framework not in FRAMEWORKS or not url or (args.check_key and not interactive):
                print("Choose a framework and --base-url. Use environment keys for automation.")
                return 2
            if args.check_key:
                key = getpass.getpass("Project telemetry key (never saved): ")
                with Supervisor(api_key=key, base_url=_origin(url), heartbeat_interval=None) as sdk:
                    if project and sdk.project_id != project:
                        return 3
                    project = sdk.project_id
            if CONFIG.is_symlink() or (
                CONFIG.exists()
                and not args.overwrite
                and (not interactive or input("Replace dixguard.json? [y/N] ").lower() != "y")
            ):
                print("Existing file preserved.")
                return 2
            if project and not re.fullmatch(r"[a-fA-F0-9-]{36}", project):
                print("Use a project UUID, never a secret.")
                return 2
            config = {"base_url": _origin(url), "project": project, "framework": framework}
            CONFIG.write_text(json.dumps(config, indent=2) + "\n", encoding="utf8")
            print(
                "Saved dixguard.json. Set DIXGUARD_API_KEY via your secret manager. "
                "Review the origin, then run dixguard doctor --use-config."
            )
            return 0
        if not isinstance(url, str) or not url:
            print("Set DIXGUARD_BASE_URL or pass --use-config for trusted settings.")
            return 2
        url = _origin(url)
        with Supervisor(base_url=url, heartbeat_interval=None) as sdk:
            if project and project != sdk.project_id:
                print("Wrong project. Check the selected project and telemetry key.")
                return 3
            if args.command == "demo":

                @sdk.agent(name="DixGuard demo")
                def parse(document: str) -> int:
                    return len(document.split())

                print("Words:", parse("Ada lives in Paris."))
                if (
                    not sdk.flush()
                    or sdk.telemetry_stats.undelivered
                    or sdk.telemetry_stats.dropped
                ):
                    print("Telemetry incomplete. Check connectivity.")
                    return 4
                print("Check Executions for DixGuard demo.")
                return 0
            print("DixGuard", version("dixguard"), "connected. Project", sdk.project_id)
            print("Capabilities:", ", ".join(sorted(sdk.capabilities)) or "legacy monitoring")
            for package in ("langgraph", "langchain-core", "openai"):
                try:
                    print(package, version(package))
                except PackageNotFoundError:
                    print(package, "not installed")
            recovery = os.getenv("DIXGUARD_RECOVERY_KEY")
            if recovery:
                if not re.fullmatch(r"dgr_[A-Za-z0-9_-]{43}", recovery):
                    print("Invalid recovery key format.")
                    return 3
                response = httpx.get(
                    url + "/v2/recovery/connection",
                    headers={"Authorization": "Bearer " + recovery},
                    timeout=5,
                    trust_env=False,
                )
                if (
                    response.status_code != 200
                    or response.json().get("project_id") != sdk.project_id
                ):
                    print("Recovery key invalid, different project or server lacks Phase 9 checks.")
                    return 3
                print("Recovery key active. Policy and live authorization still required.")
            else:
                print("Recovery key absent. Monitoring only.")
            return 0
    except AuthenticationError:
        print("Check DIXGUARD_API_KEY and project access.")
        return 3
    except (
        OSError,
        ValueError,
        TypeError,
        AttributeError,
        EOFError,
        httpx.HTTPError,
        DixGuardError,
    ):
        print("Check the configuration, server availability and HTTPS origin.")
        return 2
