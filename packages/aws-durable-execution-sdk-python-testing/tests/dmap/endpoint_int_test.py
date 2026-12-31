"""Distributed map runs through the endpoint adapter, with a scripted Lambda endpoint.

The executor, checkpoint processor and run engine run for real. The
parent's endpoint is a scripted ``Invoker``. The function endpoint is a scripted
Lambda client whose ``invoke`` runs a Python processor or reader.
"""

from __future__ import annotations

import io
import json
import threading
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pytest

from aws_durable_execution_sdk_python import (
    ReaderPage,
    process_distributed_map_items,
    read_distributed_map_page,
)
from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    DurableExecutionInvocationOutput,
    InvocationStatus,
)
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapFunctionResponseType,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapResultCollectionConfig,
    DistributedMapResultCollectionMode,
    DistributedMapSourceConfig,
    OperationAction,
    OperationStatus,
    OperationType,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.processor import (
    CheckpointProcessor,
)
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    EndpointDistributedMapFunctions,
)
from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.function_targets import (
    FunctionConfig,
    FunctionConfigs,
)
from aws_durable_execution_sdk_python_testing.invoker import (
    InvokeResponse,
    LambdaInvoker,
)
from aws_durable_execution_sdk_python_testing.model import StartDurableExecutionInput
from aws_durable_execution_sdk_python_testing.runner import WebRunner, WebRunnerConfig
from aws_durable_execution_sdk_python_testing.scheduler import Scheduler
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)
from aws_durable_execution_sdk_python_testing.web.server import WebServiceConfig


if TYPE_CHECKING:
    from aws_durable_execution_sdk_python_testing.execution import Execution

PARENT = "parent"
PROCESSOR = "doubler"


def _doubler(event: dict, context: Any) -> dict:
    return process_distributed_map_items(event, lambda item, item_ctx: item * 2)


class _ProcessorClient:
    """A Lambda client whose ``invoke`` runs the Python processor."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def invoke(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        assert kwargs["FunctionName"] == PROCESSOR
        assert kwargs["InvocationType"] == "RequestResponse"
        result = _doubler(json.loads(kwargs["Payload"]), None)
        return {"StatusCode": 200, "Payload": io.BytesIO(json.dumps(result).encode())}


class _ScriptedEndpoint:
    """An ``Invoker`` whose parent starts one distributed map and returns its results."""

    def __init__(self, source: DistributedMapSourceConfig | None = None) -> None:
        self.source = source or DistributedMapSourceConfig.create_inline(
            ["1", "2", "3"]
        )
        self.executor: Executor | None = None
        self._paginator = LambdaInvoker(Mock())
        self.invocations = 0

    def create_invocation_input(
        self, execution: Execution
    ) -> DurableExecutionInvocationInput:
        return self._paginator.create_invocation_input(execution)

    def update_endpoint(self, endpoint_url: str, region_name: str) -> None:
        raise AssertionError(endpoint_url)

    def inherit_endpoint(self, child: str, parent: str) -> None:
        raise AssertionError(child)

    def invoke(
        self,
        function_name: str,
        input: DurableExecutionInvocationInput,  # noqa: A002
        endpoint_url: str | None = None,  # noqa: ARG002
        tenant_id: str | None = None,  # noqa: ARG002
        account_id: str | None = None,  # noqa: ARG002
        region_name: str | None = None,  # noqa: ARG002
    ) -> InvokeResponse:
        assert function_name == PARENT
        assert self.executor is not None
        self.invocations += 1
        operations = input.initial_execution_state.operations
        dmap = next(
            (
                op
                for op in operations
                if op.operation_type == OperationType.DISTRIBUTED_MAP
            ),
            None,
        )
        if dmap is None:
            self.executor.checkpoint_execution(
                input.durable_execution_arn,
                input.checkpoint_token,
                [
                    OperationUpdate(
                        operation_id="dmap-1",
                        operation_type=OperationType.DISTRIBUTED_MAP,
                        action=OperationAction.START,
                        name="map",
                        distributed_map_options=DistributedMapOptions(
                            max_concurrency=2,
                            source=self.source,
                            processor=DistributedMapProcessorConfig(
                                function_name=PROCESSOR,
                                function_response_types=[
                                    DistributedMapFunctionResponseType.REPORT_BATCH_ITEM_OUTCOMES
                                ],
                                # One item per batch.
                                batch_size=1,
                            ),
                            result_collection=DistributedMapResultCollectionConfig(
                                DistributedMapResultCollectionMode.INLINE
                            ),
                        ),
                    )
                ],
            )
            return _output(InvocationStatus.PENDING)
        if dmap.status in (OperationStatus.PENDING, OperationStatus.STARTED):
            return _output(InvocationStatus.PENDING)
        details = dmap.distributed_map_details
        assert details is not None
        return _output(
            InvocationStatus.SUCCEEDED,
            result=json.dumps(
                {
                    "status": dmap.status.value,
                    "outputs": [r.output for r in details.results or []],
                }
            ),
        )


def _output(status: InvocationStatus, result: str | None = None) -> InvokeResponse:
    return InvokeResponse(
        invocation_output=DurableExecutionInvocationOutput(
            status=status, result=result
        ),
        request_id="scripted",
    )


def test_inline_run_through_the_endpoint_adapter_succeeds():
    endpoint = _ScriptedEndpoint()
    client = _ProcessorClient()
    pinned: list[str] = []

    def client_provider(parent_arn: str) -> Any:
        pinned.append(parent_arn)
        return client

    store = InMemoryExecutionStore()
    scheduler = Scheduler()
    checkpoint_processor = CheckpointProcessor(store, scheduler)
    executor = Executor(
        store=store,
        scheduler=scheduler,
        invoker=endpoint,
        checkpoint_processor=checkpoint_processor,
        distributed_map_functions=EndpointDistributedMapFunctions(
            FunctionConfigs({PROCESSOR: FunctionConfig(is_durable=False)}),
            client_provider,
        ),
    )
    checkpoint_processor.add_execution_observer(executor)
    endpoint.executor = executor
    scheduler.start()
    try:
        output = executor.start_execution(
            StartDurableExecutionInput(
                account_id="123456789012",
                function_name=PARENT,
                function_qualifier="$LATEST",
                execution_name="run",
                execution_timeout_seconds=30,
                execution_retention_period_days=1,
                input="{}",
            )
        )
        parent_arn: str = output.execution_arn or ""
        assert executor.wait_until_complete(parent_arn, timeout=20)

        parent = executor.get_execution(parent_arn)
        assert parent.result is not None
        assert json.loads(parent.result.result or "{}") == {
            "status": "SUCCEEDED",
            "outputs": ["2", "4", "6"],
        }
        # The processor client is pinned to the parent's endpoint.
        assert pinned and set(pinned) == {parent_arn}
        assert len(client.calls) == 3
        # The parent was re-invoked after the run closed.
        assert endpoint.invocations >= 2
        operation = parent.find_operation("dmap-1")[1]
        details = operation.distributed_map_details
        assert details is not None
        assert (details.success_count, details.read_count) == (3, 3)
    finally:
        executor.shutdown()
        scheduler.stop()


READER = "pager"
READER_PAGES = {0: [1, 2], 1: [3]}


def _pager(event: dict, context: Any) -> dict:
    def read_page(state: Any, max_items: int, reader_ctx: Any) -> ReaderPage:
        page: int = state["page"]
        next_state = {"page": page + 1} if page + 1 in READER_PAGES else None
        return ReaderPage(items=READER_PAGES[page], next_state=next_state)

    return read_distributed_map_page(event, read_page)


class _ReaderAndProcessorClient:
    """A Lambda client whose ``invoke`` runs the Python reader or processor."""

    def __init__(self) -> None:
        self.reader_events: list[dict[str, Any]] = []
        self.processor_calls = 0

    def invoke(self, **kwargs: Any) -> dict[str, Any]:
        assert kwargs["InvocationType"] == "RequestResponse"
        event = json.loads(kwargs["Payload"])
        if kwargs["FunctionName"] == READER:
            self.reader_events.append(event)
            result = _pager(event, None)
        else:
            assert kwargs["FunctionName"] == PROCESSOR
            self.processor_calls += 1
            result = _doubler(event, None)
        return {"StatusCode": 200, "Payload": io.BytesIO(json.dumps(result).encode())}


def test_reader_run_through_the_endpoint_adapter_succeeds():
    endpoint = _ScriptedEndpoint(
        DistributedMapSourceConfig.create_reader(READER, json.dumps({"page": 0}))
    )
    client = _ReaderAndProcessorClient()
    store = InMemoryExecutionStore()
    scheduler = Scheduler()
    checkpoint_processor = CheckpointProcessor(store, scheduler)
    executor = Executor(
        store=store,
        scheduler=scheduler,
        invoker=endpoint,
        checkpoint_processor=checkpoint_processor,
        distributed_map_functions=EndpointDistributedMapFunctions(
            FunctionConfigs(
                {
                    PROCESSOR: FunctionConfig(is_durable=False),
                    READER: FunctionConfig(is_durable=False),
                }
            ),
            lambda parent_arn: client,
        ),
    )
    checkpoint_processor.add_execution_observer(executor)
    endpoint.executor = executor
    scheduler.start()
    try:
        output = executor.start_execution(
            StartDurableExecutionInput(
                account_id="123456789012",
                function_name=PARENT,
                function_qualifier="$LATEST",
                execution_name="run",
                execution_timeout_seconds=30,
                execution_retention_period_days=1,
                input="{}",
            )
        )
        parent_arn: str = output.execution_arn or ""
        assert executor.wait_until_complete(parent_arn, timeout=20)

        parent = executor.get_execution(parent_arn)
        assert parent.result is not None
        assert json.loads(parent.result.result or "{}") == {
            "status": "SUCCEEDED",
            "outputs": ["2", "4", "6"],
        }
        # The reader received each page's nextState.
        assert [json.loads(e["state"]) for e in client.reader_events] == [
            {"page": 0},
            {"page": 1},
        ]
        assert client.processor_calls == 3
        # The parent was re-invoked after the run closed.
        assert endpoint.invocations >= 2
    finally:
        executor.shutdown()
        scheduler.stop()


class _PinningEndpoint(_ScriptedEndpoint):
    """A scripted endpoint whose pins come from a real ``LambdaInvoker``.

    The parent is pinned to endpoint A at its first invocation. That
    invocation then moves the current endpoint to B. Each invocation
    records which endpoint's client it got.
    """

    def __init__(self) -> None:
        super().__init__()
        self.pins = LambdaInvoker("A", endpoint_url="http://a", region_name="us-east-1")
        self.pins._endpoint_clients[("http://b", "us-east-1")] = "B"  # noqa: SLF001
        self.endpoints: list[tuple[str, str]] = []

    def inherit_endpoint(self, child: str, parent: str) -> None:
        self.pins.inherit_endpoint(child, parent)

    def invoke(
        self,
        function_name: str,
        input: DurableExecutionInvocationInput,  # noqa: A002
        endpoint_url: str | None = None,
        tenant_id: str | None = None,
        account_id: str | None = None,
        region_name: str | None = None,
    ) -> InvokeResponse:
        client = self.pins._get_client_for_execution(input.durable_execution_arn)  # noqa: SLF001
        self.endpoints.append((function_name, client))
        if function_name == PROCESSOR:
            event = input.initial_execution_state.operations[0].execution_details
            assert event is not None
            result = _doubler(json.loads(event.input_payload or "{}"), None)
            return _output(InvocationStatus.SUCCEEDED, result=json.dumps(result))
        if self.invocations == 0:
            self.pins.update_endpoint("http://b", "us-east-1")
        return super().invoke(function_name, input)


def test_durable_children_are_invoked_at_the_parents_pinned_endpoint():
    endpoint = _PinningEndpoint()
    store = InMemoryExecutionStore()
    scheduler = Scheduler()
    checkpoint_processor = CheckpointProcessor(store, scheduler)
    executor = Executor(
        store=store,
        scheduler=scheduler,
        invoker=endpoint,
        checkpoint_processor=checkpoint_processor,
        distributed_map_functions=EndpointDistributedMapFunctions(
            FunctionConfigs({PROCESSOR: FunctionConfig(is_durable=True)}),
            lambda parent_arn: None,
        ),
    )
    checkpoint_processor.add_execution_observer(executor)
    endpoint.executor = executor
    scheduler.start()
    try:
        output = executor.start_execution(
            StartDurableExecutionInput(
                account_id="123456789012",
                function_name=PARENT,
                function_qualifier="$LATEST",
                execution_name="run",
                execution_timeout_seconds=30,
                execution_retention_period_days=1,
                input="{}",
            )
        )
        parent_arn: str = output.execution_arn or ""
        assert executor.wait_until_complete(parent_arn, timeout=20)

        parent = executor.get_execution(parent_arn)
        assert parent.result is not None
        assert json.loads(parent.result.result or "{}") == {
            "status": "SUCCEEDED",
            "outputs": ["2", "4", "6"],
        }
        children = [e for e in endpoint.endpoints if e[0] == PROCESSOR]
        assert len(children) == 3
        # The current endpoint is B, but each child goes where its parent is pinned.
        assert endpoint.pins._current == ("http://b", "us-east-1")  # noqa: SLF001
        assert {client for _, client in children} == {"A"}
    finally:
        executor.shutdown()
        scheduler.stop()


class _BlockingProcessorClient:
    """A Lambda client whose ``invoke`` holds each processor call until released."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()

    def invoke(self, **kwargs: Any) -> dict[str, Any]:
        try:
            self.entered.set()
            assert self.release.wait(10)
            result = _doubler(json.loads(kwargs["Payload"]), None)
        finally:
            self.finished.set()
        return {"StatusCode": 200, "Payload": io.BytesIO(json.dumps(result).encode())}


def test_stopping_the_web_runner_during_a_run_stops_it_and_applies_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )
    from aws_durable_execution_sdk_python_testing.dmap.events import TimedOut

    rules: list[Any] = []
    applied: list[Any] = []
    pass_events = DistributedMapEngine._pass_events  # noqa: SLF001

    def record_rule(self: DistributedMapEngine, entries: Any) -> Any:
        # Each event is recorded as the pass reaches it, before its rule applies.
        for event in pass_events(self, entries):
            if not self.state.closed:
                rules.append(event)
            yield event

    monkeypatch.setattr(DistributedMapEngine, "_pass_events", record_rule)
    monkeypatch.setattr(
        Executor,
        "_apply_distributed_map_completion",
        lambda self, *args: applied.append(args),
    )
    endpoint = _ScriptedEndpoint()
    client = _BlockingProcessorClient()
    # The web runner's invoker runs the scripted parent and gives the
    # blocking client for every processor call.
    monkeypatch.setattr(
        LambdaInvoker, "invoke", lambda self, *args, **kwargs: endpoint.invoke(*args)
    )
    monkeypatch.setattr(LambdaInvoker, "unmarked_client_for", lambda self, arn: client)
    runner = WebRunner(
        WebRunnerConfig(
            web_service=WebServiceConfig(host="127.0.0.1", port=0),
            function_configs=FunctionConfigs(
                {PROCESSOR: FunctionConfig(is_durable=False)}
            ),
        )
    )
    runner.start()
    executor = runner._executor  # noqa: SLF001
    assert executor is not None
    endpoint.executor = executor
    try:
        executor.start_execution(
            StartDurableExecutionInput(
                account_id="123456789012",
                function_name=PARENT,
                function_qualifier="$LATEST",
                execution_name="run",
                execution_timeout_seconds=60,
                execution_retention_period_days=1,
                input="{}",
            )
        )
        assert client.entered.wait(10)
        runs = executor._distributed_map_runs  # noqa: SLF001
        (run,) = runs._runs.values()  # noqa: SLF001
        lane, engine = run.lane, run.engine
        (timeout_id,) = engine.state.timers
    finally:
        runner.stop()
    rules_at_stop = len(rules)

    client.release.set()
    assert client.finished.wait(10)
    # What the run timeout's callback does when it fires.
    engine._post(TimedOut(timeout_id))  # noqa: SLF001
    lane._thread.join(5)  # noqa: SLF001

    assert not lane.is_running()
    assert len(rules) == rules_at_stop
    assert not engine.state.closed
    assert applied == []
