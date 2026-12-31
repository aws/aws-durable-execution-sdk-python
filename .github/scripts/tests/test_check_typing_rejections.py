from __future__ import annotations

import os
import sys


sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from check_typing_rejections import compare, find_markers, parse_errors


FIXTURE = ".github/scripts/typing-rejections/distributed_map.py"
EXPECTED = {"a": frozenset({"arg-type"}), "b": frozenset({"call-overload"})}


def test_find_markers_maps_line_numbers_to_case_names() -> None:
    source = "x = 1\nbad(1)  # case: a\n# case: not-trailing\nbad(2)  # case: b\n"

    assert find_markers(source) == {2: "a", 4: "b"}


def test_parse_errors_keeps_codes_of_the_fixture_only() -> None:
    output = "\n".join(
        [
            f"{FIXTURE}:5:3: error: Bad  [arg-type]",
            f"{FIXTURE}:5:3: note: Possible overload variants:",
            f"{FIXTURE}:9: error: No overload  [call-overload]",
            "other.py:2:1: error: Elsewhere  [misc]",
        ]
    )

    assert parse_errors(output, FIXTURE) == [(5, "arg-type"), (9, "call-overload")]


def test_compare_accepts_exact_match() -> None:
    assert (
        compare(EXPECTED, {2: "a", 4: "b"}, [(2, "arg-type"), (4, "call-overload")])
        == []
    )


def test_compare_reports_missing_error() -> None:
    problems = compare(EXPECTED, {2: "a", 4: "b"}, [(2, "arg-type")])

    assert problems == ["MISSING ERROR: case b expected [call-overload], got none"]


def test_compare_reports_wrong_code_as_missing_and_unexpected() -> None:
    problems = compare(EXPECTED, {2: "a", 4: "b"}, [(2, "arg-type"), (4, "misc")])

    assert problems == [
        "MISSING ERROR: case b expected [call-overload], got none",
        "UNEXPECTED ERROR: case b reported [misc]",
    ]


def test_compare_reports_error_on_unmarked_line() -> None:
    problems = compare(
        EXPECTED, {2: "a", 4: "b"}, [(2, "arg-type"), (4, "call-overload"), (7, "misc")]
    )

    assert problems == ["UNEXPECTED ERROR: line 7 has no marker, reported [misc]"]


def test_compare_reports_expected_case_absent_from_fixture() -> None:
    problems = compare(EXPECTED, {2: "a"}, [(2, "arg-type")])

    assert problems == ["MISSING MARKER: case b has no line in the fixture"]


def test_compare_reports_marker_without_expected_codes() -> None:
    problems = compare(
        EXPECTED, {2: "a", 4: "b", 6: "c"}, [(2, "arg-type"), (4, "call-overload")]
    )

    assert problems == ["UNKNOWN CASE: c (line 6) has no expected codes"]
