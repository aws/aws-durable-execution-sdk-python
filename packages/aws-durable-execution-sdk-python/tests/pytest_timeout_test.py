"""Verify that a blocked non-daemon worker cannot keep pytest alive."""

from pathlib import Path
import subprocess
import sys
import tomllib

import pytest


def test_pytest_timeout_exits_with_blocked_worker(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[3]
    config_path = root / "pyproject.toml"
    with config_path.open("rb") as config:
        pytest_options = tomllib.load(config)["tool"]["pytest"]["ini_options"]
    assert pytest_options["timeout"] > 0

    # A signal-based timeout raises in the test thread but leaves a blocked
    # worker alive. Pytest must instead terminate the process and print stacks.
    test_file = tmp_path / "test_blocked_worker.py"
    test_file.write_text(
        "from threading import Event, Thread\n"
        "def test_blocked_worker():\n"
        "    event = Event()\n"
        "    Thread(target=event.wait).start()\n"
        "    event.wait()\n",
        encoding="utf-8",
    )
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-c",
                str(config_path),
                "-o",
                "timeout=0.2",
                str(test_file),
            ],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail("pytest left a blocked worker running after its test timeout")

    assert result.returncode != 0
    assert "Timeout" in result.stdout + result.stderr
