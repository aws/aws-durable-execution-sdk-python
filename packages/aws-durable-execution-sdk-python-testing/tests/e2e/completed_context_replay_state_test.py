"""Replay state of a completed child context, end to end.

Lambda returns a completed context to a resumed invocation without its
descendants, unless the context closed with ReplayChildren. The handler
gets the context's saved result and does not run the steps inside it
again. The first page of state travels in the invocation input. The SDK
reads the rest with GetDurableExecutionState, starting at the marker the
input carries.

Each test runs a public child-context workflow through one of the two
ways a handler reaches the runner: in process on
``DurableFunctionTestRunner``, and over HTTP on ``WebRunner`` as a Lambda
function does. The stored execution and its history keep every operation.
"""

from __future__ import annotations

import http.client
import io
import json
import os
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import patch

import boto3  # type: ignore
import pytest
from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.exceptions import InvocationError
from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    InvocationStatus,
)
from aws_durable_execution_sdk_python.lambda_service import OperationStatus
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    InvocationStartInfo,
)
from botocore.config import Config  # type: ignore

from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.invoker import create_test_lambda_context
from aws_durable_execution_sdk_python_testing.model import StartDurableExecutionInput
from aws_durable_execution_sdk_python_testing.runner import (
    ContextOperation,
    DurableFunctionCloudTestRunner,
    DurableFunctionTestResult,
    DurableFunctionTestRunner,
    WebRunner,
    WebRunnerConfig,
)
from aws_durable_execution_sdk_python_testing.stores.base import (
    ExecutionStore,
    StoreType,
)
from aws_durable_execution_sdk_python_testing.stores.filesystem import (
    FileSystemExecutionStore,
)
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)
from aws_durable_execution_sdk_python_testing.web.server import WebServiceConfig

Handler = Callable[[Any, Any], Any]

HIDDEN: list[str] = ["hidden-0", "hidden-1"]
AFTER: list[str] = ["after-0", "after-1", "after-2", "after-3", "after-4"]
# Every step returns this, so its checkpointed result is 102 bytes.
STEP_RESULT: str = "x" * 100
# The EXECUTION operation carries the name of the execution.
EXECUTION_NAME: str = "execution-name"


@pytest.fixture(autouse=True)
def _no_retry_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Executor, "RETRY_BACKOFF_SECONDS", 0)


@pytest.fixture(
    params=[StoreType.MEMORY, StoreType.FILESYSTEM], ids=["memory", "filesystem"]
)
def store_type(request: pytest.FixtureRequest) -> StoreType:
    return request.param


def _in_process_store(store_type: StoreType, directory: Path) -> ExecutionStore:
    if store_type is StoreType.FILESYSTEM:
        return FileSystemExecutionStore.create(directory)
    return InMemoryExecutionStore()


class _Workflow:
    """A child-context workflow and what each invocation of it received."""

    def __init__(self, steps_before: int, fail_first_invocation: bool = False) -> None:
        self.steps_before: list[str] = [
            f"before-{index}" for index in range(steps_before)
        ]
        self._fail_first_invocation: bool = fail_first_invocation
        # Step bodies that ran, in order.
        self.ran: list[str] = []
        # The invocation input of each invocation, as the handler got it.
        self.inputs: list[DurableExecutionInvocationInput] = []
        # Every operation name the SDK held once it had read all state pages.
        self.loaded: list[list[str]] = []

    @property
    def visible_names(self) -> list[str]:
        """Names in the replay state of the invocation that resumes the wait."""
        return [EXECUTION_NAME, *self.steps_before, "child", *AFTER, "pause"]

    def handler(self, boto3_client: Any = None) -> Handler:
        """The Lambda handler. ``boto3_client`` reaches the runner over HTTP."""
        workflow = self

        class Observer(DurableInstrumentationPlugin):
            def on_invocation_start(self, info: InvocationStartInfo) -> None:
                workflow.loaded.append(
                    [str(operation.name) for operation in info.operations.values()]
                )

        class ObserverFactory:
            def create_plugin(self, _info: InvocationStartInfo) -> Observer:
                return Observer()

        durable_handler: Handler = durable_execution(
            self._body, boto3_client=boto3_client, plugins=[ObserverFactory()]
        )

        def entrypoint(event: Any, context: Any) -> Any:
            self.inputs.append(
                event
                if isinstance(event, DurableExecutionInvocationInput)
                else DurableExecutionInvocationInput.from_json_dict(event)
            )
            return durable_handler(event, context)

        return entrypoint

    def _step(self, context: DurableContext, name: str) -> str:
        def body(_step_context: Any) -> str:
            self.ran.append(name)
            return STEP_RESULT

        return context.step(body, name=name)

    def _body(self, _event: Any, context: DurableContext) -> str:
        for name in self.steps_before:
            self._step(context, name)

        def child(child_context: DurableContext) -> str:
            for name in HIDDEN:
                self._step(child_context, name)
            return "child-result"

        result: str = context.run_in_child_context(child, name="child")
        if self._fail_first_invocation and len(self.inputs) == 1:
            msg = "fail once after the child context completed"
            raise InvocationError(msg)
        for name in AFTER:
            self._step(context, name)
        context.wait(Duration.from_seconds(1), name="pause")
        return result


def _run_in_process(
    workflow: _Workflow, store_type: StoreType, directory: Path, page_bytes: int | None
) -> DurableFunctionTestResult:
    """Run on DurableFunctionTestRunner, with the handler in this process."""
    with DurableFunctionTestRunner(
        handler=workflow.handler(),
        store=_in_process_store(store_type, directory),
        max_invocation_page_bytes=page_bytes,
        poll_interval=0.01,
        execution_timeout=60,
    ) as runner:
        arn: str = runner.run_async(input="{}", execution_name=EXECUTION_NAME)
        return runner.wait_for_result(arn, timeout=50)


class _LocalLambdaEndpoint:
    """Stands in for the Lambda client: an Invoke runs the handler here."""

    def __init__(self) -> None:
        self.handler: Handler | None = None

    def invoke(self, **kwargs: Any) -> dict[str, Any]:
        assert self.handler is not None
        output: Any = self.handler(
            json.loads(kwargs["Payload"]),
            create_test_lambda_context(function_name=kwargs["FunctionName"]),
        )
        return {
            "StatusCode": 200,
            "Payload": io.BytesIO(json.dumps(output).encode()),
        }


def _run_over_lambda_wire(
    workflow: _Workflow, store_type: StoreType, directory: Path, page_bytes: int | None
) -> DurableFunctionTestResult:
    """Run on WebRunner. Only the Lambda client it invokes handlers with is
    replaced, by one that runs the handler here. The handler checkpoints
    and reads state over HTTP, and the test starts the execution and reads
    its result over HTTP."""
    endpoint = _LocalLambdaEndpoint()
    config = WebRunnerConfig(
        web_service=WebServiceConfig(host="127.0.0.1", port=0),
        store_type=store_type,
        store_path=str(directory),
        skip_time=True,
        max_invocation_page_bytes=page_bytes,
    )
    # The clients sign their requests. Any credentials will do locally.
    credentials: dict[str, str] = {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
    }
    with (
        patch.dict(os.environ, credentials),
        patch(
            "aws_durable_execution_sdk_python_testing.runner.create_lambda_client",
            return_value=endpoint,
        ),
        WebRunner(config) as runner,
    ):
        server = runner._server  # noqa: SLF001
        assert server is not None
        port: int = server.server_address[1]
        url: str = f"http://127.0.0.1:{port}"
        endpoint.handler = workflow.handler(
            boto3.client(
                "lambda",
                endpoint_url=url,
                region_name="us-west-2",
                config=Config(retries={"max_attempts": 0}),
            )
        )
        threading.Thread(target=runner.serve_forever, daemon=True).start()
        try:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            connection.request(
                "POST",
                "/start-durable-execution",
                body=json.dumps(
                    StartDurableExecutionInput(
                        account_id="123456789012",
                        function_name="test-function",
                        function_qualifier="$LATEST",
                        execution_name=EXECUTION_NAME,
                        execution_timeout_seconds=60,
                        execution_retention_period_days=7,
                        input="{}",
                    ).to_dict()
                ),
                headers={"Content-Type": "application/json"},
            )
            arn: str = json.loads(connection.getresponse().read())["ExecutionArn"]
            connection.close()
            return DurableFunctionCloudTestRunner(
                function_name="test-function",
                lambda_endpoint=url,
                poll_interval=0.05,
            ).wait_for_result(arn, timeout=50)
        finally:
            # WebRunner.stop closes the listening socket. The serve loop
            # runs on another thread here, so end it first.
            server.shutdown()


def _names(invocation_input: DurableExecutionInvocationInput) -> list[str]:
    """Names of the operations the invocation input carries."""
    return [
        str(operation.name)
        for operation in invocation_input.initial_execution_state.operations
    ]


@pytest.mark.parametrize(
    "run", [_run_in_process, _run_over_lambda_wire], ids=["in-process", "lambda-wire"]
)
@pytest.mark.parametrize(
    ("steps_before", "page_bytes", "first_page_size"),
    [
        # EXECUTION, 97 steps and the context are 99 operations. With the
        # two hidden steps the stored list reaches 101 there, so a page cut
        # from it would end inside the context. The page holds 100.
        (97, None, 100),
        # EXECUTION, the context and three steps come to 314 bytes. The two
        # hidden steps are 204 more, so a page cut from the stored list
        # would spend the budget on them.
        (0, 350, 5),
    ],
    ids=["item-boundary", "byte-boundary"],
)
def test_resumed_invocation_reads_replay_state_without_completed_children(
    run: Callable[[_Workflow, StoreType, Path, int | None], DurableFunctionTestResult],
    store_type: StoreType,
    tmp_path: Path,
    steps_before: int,
    page_bytes: int | None,
    first_page_size: int,
) -> None:
    workflow = _Workflow(steps_before)

    result: DurableFunctionTestResult = run(workflow, store_type, tmp_path, page_bytes)

    # The first invocation suspends on the wait. The second resumes it.
    assert len(workflow.inputs) == 2
    resumed: DurableExecutionInvocationInput = workflow.inputs[1]
    assert _names(resumed) == workflow.visible_names[:first_page_size]
    assert resumed.initial_execution_state.next_marker

    # The marker of the input continued through GetDurableExecutionState:
    # the SDK ends with every visible operation once and no hidden one.
    assert workflow.loaded[1] == workflow.visible_names

    # The context returned its saved result and no step ran twice.
    assert result.status is InvocationStatus.SUCCEEDED
    assert result.result == json.dumps("child-result")
    assert workflow.ran == [*workflow.steps_before, *HIDDEN, *AFTER]

    # The result, read from the stored execution in process and from its
    # history over HTTP, keeps the hidden steps.
    child: ContextOperation = result.get_context("child")
    assert [(step.name, step.status) for step in child.child_operations] == [
        (name, OperationStatus.SUCCEEDED) for name in HIDDEN
    ]


def test_retry_lists_a_completed_child_as_updated_without_returning_it(
    store_type: StoreType, tmp_path: Path
) -> None:
    """The first invocation fails after its child context completed. The
    retry is told every operation changed, the hidden steps included, and
    receives none of them. The result and the history still show them."""
    workflow = _Workflow(steps_before=0, fail_first_invocation=True)
    store: ExecutionStore = _in_process_store(store_type, tmp_path)

    with DurableFunctionTestRunner(
        handler=workflow.handler(), store=store, poll_interval=0.01
    ) as runner:
        arn: str = runner.run_async(input="{}", execution_name=EXECUTION_NAME)
        result = runner.wait_for_result(arn, timeout=50)
        history = runner.get_execution_history(arn)

    assert result.status is InvocationStatus.SUCCEEDED
    assert result.result == json.dumps("child-result")
    assert workflow.ran == [*HIDDEN, *AFTER]

    hidden_ids: set[str] = {
        operation.operation_id
        for operation in store.load(arn).operations
        if operation.name in HIDDEN
    }
    assert len(hidden_ids) == len(HIDDEN)
    retry: DurableExecutionInvocationInput = workflow.inputs[1]
    assert hidden_ids.issubset(retry.updated_operation_ids)
    assert _names(retry) == [EXECUTION_NAME, "child"]
    assert workflow.loaded[1] == [EXECUTION_NAME, "child"]

    child: ContextOperation = result.get_context("child")
    assert [operation.name for operation in child.child_operations] == HIDDEN
    succeeded_steps: list[str | None] = [
        event.name for event in history.events if event.event_type == "StepSucceeded"
    ]
    assert succeeded_steps == [*HIDDEN, *AFTER]
