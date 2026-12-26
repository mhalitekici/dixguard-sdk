import getpass
import json
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from dixguard import cli


def test_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DIXGUARD_API_KEY", "synthetic-only")
    monkeypatch.delenv("DIXGUARD_BASE_URL", raising=False)
    args = ["init", "--non-interactive", "--base-url", "https://example.invalid"]
    assert cli.main(args) == 0
    assert cli.main(args) == 2
    assert cli.main(["doctor"]) == 2
    assert cli.main(["demo", "--recovery-guide"]) == 0
    assert (
        cli.main(
            ["init", "--non-interactive", "--base-url", "http://example.invalid", "--overwrite"]
        )
        == 2
    )
    assert "synthetic-only" not in cli.CONFIG.read_text() + capsys.readouterr().out


def test_doctor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DIXGUARD_BASE_URL", raising=False)
    monkeypatch.delenv("DIXGUARD_RECOVERY_KEY", raising=False)
    monkeypatch.setattr("builtins.input", lambda _: "")
    monkeypatch.setattr(getpass, "getpass", lambda _: "fake")
    sdk = MagicMock()
    session = sdk.return_value.__enter__.return_value
    session.project_id = "a" * 36
    session.agent.return_value = lambda f: f
    session.telemetry_stats.undelivered = session.telemetry_stats.dropped = 0
    monkeypatch.setattr(cli, "Supervisor", sdk)
    assert cli.main(["init", "--check-key"]) == 0
    assert json.loads(cli.CONFIG.read_text())["project"] == session.project_id
    assert cli.main(["doctor", "--use-config"]) == 0
    assert cli.main(["doctor", "--use-config", "--project", "wrong"]) == 3
    assert cli.main(["demo", "--use-config"]) == 0
    monkeypatch.setenv("DIXGUARD_RECOVERY_KEY", "dgr_" + "x" * 43)
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {"project_id": session.project_id}
    monkeypatch.setattr(httpx, "get", lambda *a, **kw: response)
    assert cli.main(["doctor", "--use-config"]) == 0
    response.status_code = 401
    assert cli.main(["doctor", "--use-config"]) == 3
    assert "dgr_" not in capsys.readouterr().out
