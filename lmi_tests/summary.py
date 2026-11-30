# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Render the shared report for the Python fixture's artifact directory."""

import os
from pathlib import Path

from aws_durable_execution_conformance_tests.lmi.summary import summarize


def render(directory: Path, expected_run: str | None) -> str:
    return summarize(directory, expected_run=expected_run)


if __name__ == "__main__":
    print(
        render(Path(__file__).parent / "artifacts", os.environ.get("LMI_SHARED_RUN_ID"))
    )
