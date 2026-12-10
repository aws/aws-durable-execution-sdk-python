"""Disable retries by default, and let one step opt back in.

default_retry_strategy of durable_execution applies to every step that sets no
retry_strategy. A step's own retry_strategy wins.
"""

from typing import Any

from aws_durable_execution_sdk_python.config import Duration, StepConfig
from aws_durable_execution_sdk_python.context import (
    DurableContext,
    StepContext,
    durable_step,
)
from aws_durable_execution_sdk_python.exceptions import StepError
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.retries import RetryDecision, RetryPresets


@durable_step
def fail_every_time(step_context: StepContext) -> str:
    msg = f"failed attempt {step_context.attempt}"
    raise RuntimeError(msg)


@durable_step
def fail_once(step_context: StepContext) -> int:
    if step_context.attempt == 1:
        msg = "try again"
        raise RuntimeError(msg)
    return step_context.attempt


def retry_once(_error: Exception, attempt: int) -> RetryDecision:
    if attempt < 2:  # noqa: PLR2004
        return RetryDecision.retry(Duration.from_seconds(1))
    return RetryDecision.no_retry()


@durable_execution(default_retry_strategy=RetryPresets.none())
def handler(_event: Any, context: DurableContext) -> dict[str, Any]:
    default_failure = "not-run"
    try:
        context.step(fail_every_time(), name="no-retry-by-default")
    except StepError:
        default_failure = "failed-without-retry"

    attempts = context.step(
        fail_once(),
        name="retry-override",
        config=StepConfig(retry_strategy=retry_once),
    )
    return {"default_failure": default_failure, "attempts": attempts}
