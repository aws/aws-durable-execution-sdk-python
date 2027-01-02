# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""End-to-end ``fallback_transport`` coverage through the public AI API.

The decider and its fallback run in one durable step on the local test
runner. The wait ends the invocation, and the replay after it returns the
checkpointed answer without calling either transport again.
"""

from __future__ import annotations

import copy
import json
from typing import Any

from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner

from aws_durable_execution_sdk_python_extensions.ai import (
    DeciderRequest,
    decider,
    fallback_transport,
)


class _FakeDecider:
    """A transport that records requests and returns one reply."""

    def __init__(self, reply: dict[str, Any]) -> None:
        self.reply = reply
        self.requests: list[DeciderRequest] = []

    def __call__(self, request: DeciderRequest) -> Any:
        self.requests.append(copy.deepcopy(request))
        return self.reply


def _answers(values: dict[str, Any]) -> dict[str, Any]:
    return {"model": "fake", "answers": values}


def test_fallback_runs_in_the_decider_step_and_replays_once() -> None:
    primary = _FakeDecider(
        _answers(
            {
                "answer": {
                    "type": "choice",
                    "choice": "billing",
                    "probabilities": {
                        "billing": 0.4,
                        "sales": 0.6,
                    },
                }
            }
        )
    )
    fallback = _FakeDecider(
        _answers(
            {
                "answer": {
                    "type": "choice",
                    "choice": "sales",
                    "probabilities": {
                        "billing": 0.1,
                        "sales": 0.9,
                    },
                }
            }
        )
    )
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    @durable_execution
    def handler(_event: Any, context: DurableContext) -> str:
        answer = decide.classify(context, "Which team?", ["billing", "sales"], "help")
        context.wait(Duration.from_seconds(1), name="pause")
        return answer

    with DurableFunctionTestRunner(handler=handler, poll_interval=0.05) as runner:
        result = runner.run(input="{}", execution_timeout=30)

    assert result.status.value == "SUCCEEDED", result.error
    assert json.loads(result.result) == "sales"
    # The wait replayed the step. Neither transport ran again.
    assert len(primary.requests) == 1
    assert len(fallback.requests) == 1
    assert fallback.requests == primary.requests
