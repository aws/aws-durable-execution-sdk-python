"""A resumed invocation receives the replay state that Lambda sends.

Lambda omits the descendants of a completed context whose ReplayChildren is
not true from invocation input and GetDurableExecutionState. The SDK replays
such a context from its saved result. A context that closes with
ReplayChildren keeps its children, and the SDK runs it again to rebuild the
result.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.constants import CHECKPOINT_SIZE_LIMIT_BYTES
from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    DurableExecutionInvocationInputWithClient,
    InvocationStatus,
)
from aws_durable_execution_sdk_python.lambda_service import (
    Operation,
    OperationType as ServiceOperationType,
)
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    InvocationStartInfo,
    OperationType,
)
from aws_durable_execution_sdk_python.types import StepContext

from aws_durable_execution_sdk_python_testing.invoker import (
    LambdaInvoker,
    create_test_lambda_context,
)
from aws_durable_execution_sdk_python_testing.model import Event
from aws_durable_execution_sdk_python_testing.runner import (
    DurableFunctionTestResult,
    DurableFunctionTestRunner,
)
from aws_durable_execution_sdk_python_testing.stores.base import ExecutionStore
from aws_durable_execution_sdk_python_testing.stores.filesystem import (
    FileSystemExecutionStore,
)
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)


EXECUTION = "<execution>"


@pytest.fixture(params=["memory", "filesystem"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> ExecutionStore:
    if request.param == "filesystem":
        return FileSystemExecutionStore.create(tmp_path)
    return InMemoryExecutionStore()


@pytest.fixture(params=[False, True], ids=["in-process", "lambda-wire"])
def lambda_wire(request: pytest.FixtureRequest) -> bool:
    return request.param


@dataclass(frozen=True)
class _Run:
    result: DurableFunctionTestResult
    # The operations each invocation started with, by name, in state order.
    replay_states: list[list[str | None]]
    # The JSON invocation payloads; empty unless the run used the Lambda wire.
    payloads: list[dict[str, Any]]
    # The operations the store holds after the run, by name.
    stored_names: list[str | None]
    history: list[Event]


def _run(body: Any, store: ExecutionStore, *, lambda_wire: bool) -> _Run:
    """Run ``body`` to completion and record what each invocation received.

    With ``lambda_wire``, each invocation goes through ``LambdaInvoker``, so
    the handler receives the JSON payload that a Lambda function receives.
    """
    starts: list[InvocationStartInfo] = []
    payloads: list[dict[str, Any]] = []

    class Observer(DurableInstrumentationPlugin):
        def on_invocation_start(self, info: InvocationStartInfo) -> None:
            starts.append(info)

    class ObserverFactory:
        def create_plugin(self, _info: InvocationStartInfo) -> Observer:
            return Observer()

    handler = durable_execution(body, plugins=[ObserverFactory()])

    with DurableFunctionTestRunner(
        handler=handler, store=store, poll_interval=0.01, execution_timeout=30
    ) as runner:
        if lambda_wire:

            def invoke(**kwargs: Any) -> dict[str, Any]:
                payload: dict[str, Any] = json.loads(kwargs["Payload"])
                payloads.append(payload)
                event = DurableExecutionInvocationInputWithClient.from_durable_execution_invocation_input(
                    DurableExecutionInvocationInput.from_json_dict(payload),
                    runner._service_client,  # noqa: SLF001
                )
                output = handler(event, create_test_lambda_context())
                return {
                    "StatusCode": 200,
                    "Payload": BytesIO(json.dumps(output).encode()),
                    "ResponseMetadata": {"HTTPHeaders": {}},
                }

            # The runner has no public option for the Lambda wire in process.
            runner._executor._invoker = LambdaInvoker(  # noqa: SLF001
                Mock(invoke=Mock(side_effect=invoke))
            )
        arn = runner.run_async(input="{}")
        result = runner.wait_for_result(arn, timeout=25)
        history = runner.get_execution_history(arn).events

    return _Run(
        result=result,
        replay_states=[
            [
                operation.name
                for operation in info.operations.values()
                if operation.operation_type is not OperationType.EXECUTION
            ]
            for info in starts
        ],
        payloads=payloads,
        stored_names=[
            operation.name for operation in store.load(arn).get_assertable_operations()
        ],
        history=history,
    )


def _context_details(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        operation["Name"]: operation["ContextDetails"]
        for operation in payload["InitialExecutionState"]["Operations"]
        if operation["Type"] == "CONTEXT"
    }


def test_resume_omits_children_of_completed_context(
    store: ExecutionStore,
    lambda_wire: bool,
) -> None:
    """The child context closes without ReplayChildren. The resumed
    invocation receives the context without its step, returns the saved
    result, and runs neither the child nor the step body again."""
    child_calls: list[str] = []
    step_calls: list[str] = []

    def add(_step_context: StepContext) -> int:
        step_calls.append("add")
        return 3

    def child(context: DurableContext) -> int:
        child_calls.append("sum")
        return context.step(add, name="add")

    def body(_event: Any, context: DurableContext) -> int:
        total: int = context.run_in_child_context(child, name="sum")
        context.wait(Duration.from_seconds(1), name="pause")
        return total

    run = _run(body, store, lambda_wire=lambda_wire)

    assert run.result.status is InvocationStatus.SUCCEEDED
    assert run.result.result == "3"
    assert step_calls == ["add"]
    assert child_calls == ["sum"]
    assert run.replay_states == [[], ["sum", "pause"]]
    if lambda_wire:
        assert _context_details(run.payloads[1]) == {
            "sum": {"Result": "3", "ReplayChildren": False}
        }

    # Stored operations, inspection and history keep the omitted step.
    assert run.stored_names == ["sum", "add", "pause"]
    assert run.result.get_context("sum").get_step("add").result == "3"
    assert [
        event.name for event in run.history if event.event_type == "StepSucceeded"
    ] == ["add"]


def test_resume_keeps_children_of_context_closed_with_replay_children(
    lambda_wire: bool,
) -> None:
    """A result over the checkpoint size limit closes the child context with
    ReplayChildren. The resumed invocation receives its step, runs the child
    again to rebuild the result, and takes the step result from the state."""
    large_calls: list[str] = []
    small_calls: list[str] = []
    step_calls: list[str] = []

    def make(_step_context: StepContext) -> str:
        step_calls.append("make")
        return "x"

    def small(_context: DurableContext) -> str:
        small_calls.append("small")
        return "small"

    def large(context: DurableContext) -> str:
        large_calls.append("large")
        seed: str = context.step(make, name="make")
        return seed * CHECKPOINT_SIZE_LIMIT_BYTES

    def body(_event: Any, context: DurableContext) -> int:
        context.run_in_child_context(small, name="small")
        value: str = context.run_in_child_context(large, name="large")
        context.wait(Duration.from_seconds(1), name="pause")
        return len(value)

    run = _run(body, InMemoryExecutionStore(), lambda_wire=lambda_wire)

    assert run.result.status is InvocationStatus.SUCCEEDED
    assert run.result.result == json.dumps(CHECKPOINT_SIZE_LIMIT_BYTES)
    assert step_calls == ["make"]
    assert small_calls == ["small"]
    assert large_calls == ["large", "large"]
    assert run.replay_states == [[], ["small", "large", "make", "pause"]]
    if lambda_wire:
        assert _context_details(run.payloads[1]) == {
            "small": {"Result": '"small"', "ReplayChildren": False},
            "large": {"Result": "", "ReplayChildren": True},
        }


def test_resume_omits_retained_children_under_completed_outer_context(
    lambda_wire: bool,
) -> None:
    """The inner context closes with ReplayChildren, but the outer one
    closes without it. The resumed invocation receives only the outer
    context and replays it from its saved result."""
    inner_calls: list[str] = []

    def inner(context: DurableContext) -> str:
        inner_calls.append("inner")
        seed: str = context.step(lambda _step_context: "x", name="deep")
        return seed * CHECKPOINT_SIZE_LIMIT_BYTES

    def outer(context: DurableContext) -> int:
        value: str = context.run_in_child_context(inner, name="inner")
        return len(value)

    def body(_event: Any, context: DurableContext) -> int:
        length: int = context.run_in_child_context(outer, name="outer")
        context.wait(Duration.from_seconds(1), name="pause")
        return length

    run = _run(body, InMemoryExecutionStore(), lambda_wire=lambda_wire)

    assert run.result.status is InvocationStatus.SUCCEEDED
    assert run.result.result == json.dumps(CHECKPOINT_SIZE_LIMIT_BYTES)
    assert inner_calls == ["inner"]
    assert run.replay_states == [[], ["outer", "pause"]]
    assert run.stored_names == ["outer", "inner", "deep", "pause"]


def test_in_process_state_read_pages_replay_state_by_the_runner_budget() -> None:
    """The invocation input and the in-process GetDurableExecutionState page
    the same replay state with the runner's byte budget. A marker from the
    input continues through the state read to every visible operation."""
    pages_per_invocation: list[list[list[str | None]]] = []

    def names(operations: list[Operation]) -> list[str | None]:
        return [
            EXECUTION
            if operation.operation_type is ServiceOperationType.EXECUTION
            else operation.name
            for operation in operations
        ]

    def child(context: DurableContext) -> int:
        return context.step(lambda _step_context: 3, name="add")

    def body(_event: Any, context: DurableContext) -> int:
        total: int = context.run_in_child_context(child, name="sum")
        context.wait(Duration.from_seconds(1), name="pause")
        return total

    handler = durable_execution(body)

    def entrypoint(
        event: DurableExecutionInvocationInputWithClient, context: Any
    ) -> Any:
        state = event.initial_execution_state
        pages = [names(state.operations)]
        marker: str | None = state.next_marker
        while marker:
            page = event.service_client.get_execution_state(
                event.durable_execution_arn, event.checkpoint_token, marker
            )
            pages.append(names(page.operations))
            marker = page.next_marker
        pages_per_invocation.append(pages)
        return handler(event, context)

    # A budget of one byte puts each operation on its own page.
    with DurableFunctionTestRunner(
        handler=entrypoint, max_invocation_page_bytes=1, poll_interval=0.01
    ) as runner:
        result = runner.run(input="{}", execution_timeout=30)

    assert result.status is InvocationStatus.SUCCEEDED
    assert result.result == "3"
    assert pages_per_invocation == [
        [[EXECUTION]],
        [[EXECUTION], ["sum"], ["pause"]],
    ]
