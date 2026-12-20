import os
import runpy
import subprocess
import sys
import venv
from pathlib import Path
from typing import NoReturn

import pytest


def test_wheel_verifier_keeps_the_venv_interpreter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment = tmp_path / "wheel-env"
    use_symlinks = os.name != "nt"
    venv.EnvBuilder(symlinks=use_symlinks).create(environment)
    interpreter = Path("wheel-env") / ("bin/python" if use_symlinks else "Scripts/python.exe")
    monkeypatch.chdir(tmp_path)
    if use_symlinks:
        assert interpreter.is_symlink()

    class InterpreterVerified(Exception):
        pass

    run = subprocess.run

    def check_interpreter(command: list[str], *, cwd: str, **_kwargs: object) -> NoReturn:
        # The verifier changes directory before it launches an example.
        result = run(
            [*command[:2], "-c", "import sys; print(sys.prefix)"],
            cwd=cwd,
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert Path(result.stdout.strip()).samefile(environment)
        raise InterpreterVerified

    monkeypatch.setattr(sys, "argv", ["tests.verify_wheel", str(interpreter)])
    monkeypatch.setattr(subprocess, "run", check_interpreter)
    with pytest.raises(InterpreterVerified):
        runpy.run_module("tests.verify_wheel", run_name="__main__")
