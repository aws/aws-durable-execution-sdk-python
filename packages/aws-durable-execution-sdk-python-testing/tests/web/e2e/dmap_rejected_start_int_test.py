"""A rejected distributed map START fails the execution through the HTTP checkpoint endpoint.

The parent runs as a Lambda at an endpoint would. It receives the Invoke
payload and checkpoints over HTTP to a live WebServer with a boto3 client.
"""

from __future__ import annotations

import json
import threading
from typing import Any

import boto3  # type: ignore
from aws_durable_execution_sdk_python.config import (
    DistributedMapProcessor,
    DistributedMapSource,
)
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    durable_execution,
)
from botocore.config import Config  # type: ignore

from aws_durable_execution_sdk_python_testing.checkpoint.processor import (
    CheckpointProcessor,
)
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    S3_SOURCE_UNSUPPORTED_MESSAGE,
)
from aws_durable_execution_sdk_python_testing.execution import Execution
from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.invoker import (
    InvokeResponse,
    LambdaInvoker,
    create_test_lambda_context,
)
from aws_durable_execution_sdk_python_testing.model import StartDurableExecutionInput
from aws_durable_execution_sdk_python_testing.scheduler import Scheduler
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)
from aws_durable_execution_sdk_python_testing.web.server import (
    WebServer,
    WebServiceConfig,
)

_CHECKPOINT = "lambda.CheckpointDurableExecution"


def _checkpoint_client(port: int) -> Any:
    """A boto3 Lambda client that also sends DistributedMapOptions.

    The installed botocore Lambda model has no DistributedMapOptions member, so
    its serializer raises on one. The client removes the member before
    serializing and puts it back into the request body before signing.
    """
    client = boto3.client(
        "lambda",
        endpoint_url=f"http://127.0.0.1:{port}",
        region_name="us-west-2",
        aws_access_key_id="x",  # noqa: S106 - test stub
        aws_secret_access_key="y",  # noqa: S106 - test stub
        config=Config(retries={"max_attempts": 0}),
    )
    removed: dict[str, Any] = {}

    def remove_options(params: dict[str, Any], **_kwargs: Any) -> None:
        removed.clear()
        for update in params.get("Updates", []):
            if "DistributedMapOptions" in update:
                removed[update["Id"]] = update.pop("DistributedMapOptions")

    def restore_options(request: Any, **_kwargs: Any) -> None:
        if not removed:
            return
        body = json.loads(request.data)
        for update in body["Updates"]:
            if update["Id"] in removed:
                update["DistributedMapOptions"] = removed[update["Id"]]
        request.data = json.dumps(body).encode()
        request.headers["Content-Length"] = str(len(request.data))

    client.meta.events.register(f"before-parameter-build.{_CHECKPOINT}", remove_options)
    client.meta.events.register(f"before-sign.{_CHECKPOINT}", restore_options)
    return client


class _EndpointParent:
    """An Invoker that runs the parent handler on the Invoke payload."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self._input_builder = LambdaInvoker(None)

    def create_invocation_input(
        self, execution: Execution
    ) -> DurableExecutionInvocationInput:
        return self._input_builder.create_invocation_input(execution)

    def invoke(
        self,
        function_name: str,
        input: DurableExecutionInvocationInput,  # noqa: A002
        *args: Any,  # noqa: ARG002
        **kwargs: Any,  # noqa: ARG002
    ) -> InvokeResponse:
        event = json.loads(json.dumps(input.to_json_dict()))
        context = create_test_lambda_context(function_name=function_name)
        output = self._handler(event, context)
        return InvokeResponse.from_output(output, context.aws_request_id)

    def update_endpoint(self, *args: Any, **kwargs: Any) -> None:  # noqa: ARG002
        return None

    def inherit_endpoint(self, *args: Any, **kwargs: Any) -> None:  # noqa: ARG002
        return None


def test_a_rejected_start_fails_the_execution_at_the_http_checkpoint_endpoint() -> None:
    store = InMemoryExecutionStore()
    scheduler = Scheduler()
    checkpoint_processor = CheckpointProcessor(store=store, scheduler=scheduler)
    server_port: list[int] = []

    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            DistributedMapSource.s3_json_lines("s3://bucket/items.jsonl"),
            DistributedMapProcessor.report_item_outcomes("proc"),
            max_concurrency=1,
            name="rejected",
        )
        return "not-reached"

    def handler(event: Any, context: Any) -> Any:
        client = _checkpoint_client(server_port[0])
        return durable_execution(parent, boto3_client=client)(event, context)

    executor = Executor(
        store=store,
        scheduler=scheduler,
        invoker=_EndpointParent(handler),
        checkpoint_processor=checkpoint_processor,
    )
    checkpoint_processor.add_execution_observer(executor)
    scheduler.start()
    server = WebServer(WebServiceConfig(host="127.0.0.1", port=0), executor)
    server_port.append(server.server_address[1])
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    try:
        output = executor.start_execution(
            StartDurableExecutionInput(
                account_id="123456789012",
                function_name="parent",
                function_qualifier="$LATEST",
                execution_name="run",
                execution_timeout_seconds=60,
                execution_retention_period_days=1,
                input="{}",
            )
        )
        arn: str = output.execution_arn or ""
        assert executor.wait_until_complete(arn, timeout=50)

        execution = executor.get_execution(arn)
        assert execution.result is not None
        assert execution.result.error is not None
        assert execution.result.error.message is not None
        # The SDK fails the execution with the service error it received.
        assert S3_SOURCE_UNSUPPORTED_MESSAGE in execution.result.error.message
        assert execution.result.error.type == (
            "aws_durable_execution_sdk_python.exceptions.CheckpointError"
        )
        assert [
            op.operation_id for op in execution.operations if op.name == "rejected"
        ] == []
    finally:
        server.shutdown()
        serving.join(5)
        assert not serving.is_alive()
        server.server_close()
        executor.shutdown()
        scheduler.stop()
