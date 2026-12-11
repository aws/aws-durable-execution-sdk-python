#!/usr/bin/env python3
"""Verify that mypy rejects the known-bad calls in scripts/typing-rejections/.

Each line of a fixture that ends in ``# case: <name>`` must produce exactly the
error codes listed for ``<name>`` in EXPECTED_CODES. A missing error means a
signature no longer rejects a call it must reject. An unexpected error means
the fixture, or the code under test, changed in a way this check does not
describe. Only error codes are compared, never message text.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE = Path(".github/scripts/typing-rejections/distributed_map.py")

EXPECTED_CODES: dict[str, frozenset[str]] = {
    "inline-item-serdes": frozenset({"misc"}),
    "reader-state-serdes": frozenset({"misc"}),
    "items-non-durable-item-serdes": frozenset({"arg-type"}),
    "items-non-durable-result-serdes": frozenset({"arg-type"}),
    "items-durable-item-serdes": frozenset({"arg-type"}),
    "items-durable-result-serdes": frozenset({"arg-type"}),
    "items-durable-plain-context": frozenset({"call-overload"}),
    "batch-item-serdes": frozenset({"arg-type"}),
    "reader-page-item-serdes": frozenset({"arg-type"}),
    "reader-page-state-serdes": frozenset({"arg-type"}),
    "count-with-sample-size": frozenset({"call-arg"}),
    "listed-objects-key": frozenset({"call-arg"}),
}

_MARKER = re.compile(r"^\s*[^#\s].*#\s*case:\s*(?P<case>[\w-]+)\s*$")
_ERROR = re.compile(r":(?P<line>\d+):(?:\d+:)?\s*error:.*\[(?P<code>[\w-]+)\]\s*$")


def find_markers(source: str) -> dict[int, str]:
    """Map each 1-based line number to the case named by its trailing marker."""
    markers: dict[int, str] = {}
    for number, text in enumerate(source.splitlines(), start=1):
        match = _MARKER.search(text)
        if match:
            markers[number] = match.group("case")
    return markers


def parse_errors(output: str, fixture_name: str) -> list[tuple[int, str]]:
    """Return the (line, error code) pairs mypy reported for the fixture file."""
    errors: list[tuple[int, str]] = []
    for text in output.splitlines():
        if not text.startswith(fixture_name):
            continue
        match = _ERROR.search(text[len(fixture_name) :])
        if match:
            errors.append((int(match.group("line")), match.group("code")))
    return errors


def compare(
    expected: dict[str, frozenset[str]],
    markers: dict[int, str],
    errors: list[tuple[int, str]],
) -> list[str]:
    """Return one message per missing marker, missing error or unexpected error."""
    problems: list[str] = []
    codes_by_line: dict[int, set[str]] = {}
    for line, code in errors:
        codes_by_line.setdefault(line, set()).add(code)

    marked_cases = set(markers.values())
    for case in sorted(expected.keys() - marked_cases):
        problems.append(f"MISSING MARKER: case {case} has no line in the fixture")
    for line, case in sorted(markers.items()):
        if case not in expected:
            problems.append(f"UNKNOWN CASE: {case} (line {line}) has no expected codes")

    for line, case in sorted(markers.items()):
        if case not in expected:
            continue
        actual = codes_by_line.pop(line, set())
        for code in sorted(expected[case] - actual):
            problems.append(f"MISSING ERROR: case {case} expected [{code}], got none")
        for code in sorted(actual - expected[case]):
            problems.append(f"UNEXPECTED ERROR: case {case} reported [{code}]")

    for line, codes in sorted(codes_by_line.items()):
        for code in sorted(codes):
            problems.append(
                f"UNEXPECTED ERROR: line {line} has no marker, reported [{code}]"
            )
    return problems


def run_mypy(fixture: Path) -> str:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--show-error-codes",
            "--no-error-summary",
            "--no-pretty",
            "--hide-error-context",
            "--show-column-numbers",
            str(fixture),
        ],
        capture_output=True,
        text=True,
        check=False,
        cwd=REPO_ROOT,
    )
    if result.returncode > 1:
        raise RuntimeError(f"mypy failed to run:\n{result.stdout}{result.stderr}")
    return result.stdout


def main() -> int:
    output = run_mypy(FIXTURE)
    markers = find_markers((REPO_ROOT / FIXTURE).read_text(encoding="utf-8"))
    errors = parse_errors(output, FIXTURE.as_posix())
    problems = compare(EXPECTED_CODES, markers, errors)

    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1

    for _, case in sorted(markers.items()):
        print(
            f"{case}: rejected as expected [{', '.join(sorted(EXPECTED_CODES[case]))}]"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
