# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""User-agent marker for default boto3 clients in this package."""

from __future__ import annotations

from aws_durable_execution_sdk_python_compute_worker.__about__ import __version__


def user_agent_extra(feature: str) -> str:
    """Return the ``user_agent_extra`` string for ``feature``."""
    return f"aws-durable-execution-sdk-python-compute-worker/{__version__} md/{feature}"
