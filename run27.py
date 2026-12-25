"""Run from a checkout using a private Python environment."""

import hashlib
import os
import subprocess
import sys
import venv
from pathlib import Path


def main():
    if sys.version_info[:2] not in ((3, 11), (3, 12)):
        raise SystemExit("Run with Python 3.11 or 3.12")
    repo = Path(__file__).resolve().parent
    env = repo / ".venv-27"
    python = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    marker = env / "requirements.sha256"
    digest = hashlib.sha256((repo / "pyproject.toml").read_bytes()).hexdigest()
    if not python.is_file() or not marker.exists() or marker.read_text() != digest:
        print("Preparing .venv-27 with project dependencies...", flush=True)
        venv.create(env, with_pip=True)
        subprocess.run(
            [
                str(python),
                "-I",
                "-m",
                "pip",
                "install",
                "--disable-pip-version-check",
                ".[features,window]",
            ],
            cwd=repo,
            check=True,
        )
        marker.write_text(digest)
    # Always execute the checked-out sources, including changes after installation.
    result = subprocess.run(
        [str(python), "-u", "-m", "dfoh.auto27", *sys.argv[1:]],
        env={**os.environ, "PYTHONPATH": str(repo / "src")},
    )
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
