"""Send the execution ARN to an SQS queue when a step pauses the execution.

Experimental: StepConfig.on_pause and StepPauseInfo may change or be removed
in a future release.

The step pauses the execution after its first failed attempt. After the pause,
on_pause sends the execution ARN to the queue in the PAUSED_QUEUE_URL
environment variable. Create the queue and set PAUSED_QUEUE_URL yourself.
Without the variable, on_pause raises, the SDK logs a warning, and the
execution stays paused.

resume_handler below is a sample consumer with the queue as its event source
and a batch size of 1. It calls ResumeDurableExecution with the ARN, and the
next attempt then runs. Turn it on only when the executions should continue,
for example after the partner API recovers. A resume while the paused
invocation still runs can cancel the pause or fail with
ResourceConflictException. If the call fails, resume_handler raises and SQS
delivers the message again.

on_pause runs at most once per pause, and it does not run on replay. Use the
EventBridge "Durable Execution Status Change" event with status PAUSED as a
backup signal.

The function's execution role needs lambda:PauseDurableExecution on its own
durable executions and sqs:SendMessage on the queue. The consumer's role needs
lambda:ResumeDurableExecution, plus sqs:ReceiveMessage, sqs:DeleteMessage and
sqs:GetQueueAttributes when the queue is its event source.
"""

import json
import os
from typing import Any

import boto3

from aws_durable_execution_sdk_python.config import StepConfig, StepPauseInfo
from aws_durable_execution_sdk_python.context import (
    DurableContext,
    StepContext,
    durable_step,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.retries import (
    RetryStrategyConfig,
    create_retry_strategy,
)


@durable_step
def call_partner_api(step_context: StepContext) -> str:
    # Fail on the first attempt and succeed on attempt 2.
    if step_context.attempt < 2:
        msg = f"Partner API unavailable on attempt {step_context.attempt}"
        raise RuntimeError(msg)
    return "Partner API answered"


def send_to_paused_queue(info: StepPauseInfo) -> None:
    boto3.client("sqs").send_message(
        QueueUrl=os.environ["PAUSED_QUEUE_URL"],
        MessageBody=json.dumps(
            {
                "durableExecutionArn": info.durable_execution_arn,
                "stepName": info.step_name,
                "attempt": info.attempt,
                "error": str(info.error),
            }
        ),
    )


@durable_execution
def handler(_event: Any, context: DurableContext) -> str:
    config = StepConfig(
        retry_strategy=create_retry_strategy(
            RetryStrategyConfig(
                max_attempts=3,
                retryable_error_types=[RuntimeError],
                pause_every=1,
            )
        ),
        on_pause=send_to_paused_queue,
    )

    result: str = context.step(call_partner_api(), config=config)
    return result


def resume_handler(event: dict[str, Any], _context: Any) -> None:
    """Resume the execution in one message of the paused queue."""
    message = json.loads(event["Records"][0]["body"])
    boto3.client("lambda").resume_durable_execution(
        DurableExecutionArn=message["durableExecutionArn"]
    )
