# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Integrity checks for the shared inline-transport fixture."""

from __future__ import annotations

import hashlib
from pathlib import Path


FIXTURE = Path(__file__).with_name("inline_fixture")


def test_fixture_bytes_match_the_shared_sha256sums() -> None:
    entries = {
        name: digest
        for digest, name in (
            line.split(maxsplit=1)
            for line in (FIXTURE / "SHA256SUMS").read_text().splitlines()
            if line.strip()
        )
    }
    files = {
        str(path.relative_to(FIXTURE))
        for path in FIXTURE.rglob("*")
        if path.is_file() and path.name != "SHA256SUMS"
    }

    assert files == set(entries)
    for name, expected in entries.items():
        actual = hashlib.sha256((FIXTURE / name).read_bytes()).hexdigest()
        assert actual == expected, name
