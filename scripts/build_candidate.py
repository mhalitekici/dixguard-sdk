"""Build private candidate distributions from a Git commit and record their provenance."""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import zlib
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def build_candidate(ref: str, output: Path) -> None:
    commit = git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
    epoch = git("show", "-s", "--format=%ct", commit)
    if output.exists() and any(output.iterdir()):
        raise SystemExit(f"Use an empty output directory: {output}")

    with TemporaryDirectory() as temporary:
        work = Path(temporary)
        archive, source, dist = work / "source.zip", work / "source", work / "dist"
        subprocess.run(
            [
                "git",
                "-c",
                "core.autocrlf=false",
                "-c",
                "core.eol=lf",
                "archive",
                "--format=zip",
                "-o",
                str(archive),
                commit,
            ],
            cwd=ROOT,
            check=True,
        )
        shutil.unpack_archive(str(archive), str(source))
        subprocess.run(
            [sys.executable, "-m", "build", "--outdir", str(dist)],
            cwd=source,
            env={**os.environ, "SOURCE_DATE_EPOCH": epoch},
            check=True,
        )
        artifacts = {
            path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(dist.iterdir())
        }
        manifest = {
            "commit": commit,
            "source_date_epoch": int(epoch),
            "environment": {
                "system": platform.system(),
                "python": platform.python_version(),
                "build": version("build"),
                "zlib": zlib.ZLIB_RUNTIME_VERSION,
            },
            "sha256": artifacts,
        }
        output.mkdir(parents=True, exist_ok=True)
        for name in artifacts:
            shutil.copyfile(dist / name, output / name)
        (output / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ref", default="HEAD")
    parser.add_argument("--outdir", type=Path, required=True)
    args = parser.parse_args()
    build_candidate(args.ref, args.outdir.resolve())
