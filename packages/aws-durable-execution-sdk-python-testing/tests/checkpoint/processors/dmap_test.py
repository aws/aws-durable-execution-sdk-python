"""Tests for the DISTRIBUTED_MAP operation processor."""

from datetime import UTC, datetime

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapDetails,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapSourceConfig,
    Operation,
    OperationAction,
    OperationStatus,
    OperationSubType,
    OperationType,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.effects import (
    DistributedMapStarted,
)
from aws_durable_execution_sdk_python_testing.checkpoint.processors.dmap import (
    DistributedMapProcessor,
)
from aws_durable_execution_sdk_python_testing.checkpoint.transformer import (
    CheckpointRequestDispatcher,
)
from aws_durable_execution_sdk_python_testing.execution import Execution
from aws_durable_execution_sdk_python_testing.model import StartDurableExecutionInput
from aws_durable_execution_sdk_python_testing.observer import ExecutionNotifier


NOW = datetime(2024, 1, 1, tzinfo=UTC)

OPTIONS = DistributedMapOptions(
    max_concurrency=2,
    source=DistributedMapSourceConfig.create_inline(['"a"', '"b"']),
    processor=DistributedMapProcessorConfig(function_name="proc"),
)


def _update(
    options: DistributedMapOptions | None = OPTIONS,
) -> OperationUpdate:
    return OperationUpdate(
        operation_id="dmap-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        sub_type=OperationSubType.DISTRIBUTED_MAP,
        action=OperationAction.START,
        name="my-map",
        parent_id="ctx-1",
        distributed_map_options=options,
    )


def test_start_records_pending_operation_and_started_effect():
    notifier = ExecutionNotifier()

    operation = DistributedMapProcessor().process(
        _update(), None, notifier, "arn-parent", NOW
    )

    assert operation == Operation(
        operation_id="dmap-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        status=OperationStatus.PENDING,
        parent_id="ctx-1",
        name="my-map",
        start_timestamp=NOW,
        end_timestamp=None,
        sub_type=OperationSubType.DISTRIBUTED_MAP,
        distributed_map_details=DistributedMapDetails(),
    )
    # A pending map serializes DistributedMapDetails as {}.
    assert operation.to_dict()["DistributedMapDetails"] == {}
    assert notifier.effects == [
        DistributedMapStarted(
            execution_arn="arn-parent", operation_id="dmap-1", options=OPTIONS
        )
    ]


def _empty_execution() -> Execution:
    return Execution(
        "arn-parent",
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name="fn",
            function_qualifier="$LATEST",
            execution_name="exec",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        [],
    )


def test_dispatcher_routes_distributed_map_and_stores_the_start_update():
    execution = _empty_execution()
    touched: list[str] = []

    effects = CheckpointRequestDispatcher().apply_updates(
        execution, [_update()], None, touched.append, NOW
    )

    assert [op.status for op in execution.operations] == [OperationStatus.PENDING]
    assert execution.updates == [_update()]
    # A PENDING map is sized by its compact serialized start options.
    assert execution.operation_size_bytes["dmap-1"] == len(
        b'{"MaxConcurrency":2,"Source":{"Type":"INLINE","InlineSourceConfig":'
        b'{"Items":["\\"a\\"","\\"b\\""]}},"Processor":{"FunctionName":"proc"}}'
    )
    assert touched == ["dmap-1"]
    assert effects == [
        DistributedMapStarted(
            execution_arn="arn-parent", operation_id="dmap-1", options=OPTIONS
        )
    ]


def test_dispatcher_sizes_distributed_map_options_in_utf8_bytes():
    execution = _empty_execution()
    options = DistributedMapOptions(
        max_concurrency=1,
        source=DistributedMapSourceConfig.create_inline(['"é"']),
        processor=DistributedMapProcessorConfig(function_name="proc"),
    )

    CheckpointRequestDispatcher().apply_updates(
        execution, [_update(options=options)], None, lambda _: None, NOW
    )

    assert execution.operation_size_bytes["dmap-1"] == len(
        '{"MaxConcurrency":1,"Source":{"Type":"INLINE","InlineSourceConfig":'
        '{"Items":["\\"é\\""]}},"Processor":{"FunctionName":"proc"}}'.encode()
    )
