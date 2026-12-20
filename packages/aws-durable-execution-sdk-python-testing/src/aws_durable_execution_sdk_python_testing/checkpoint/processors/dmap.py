"""Distributed map operation processor for DISTRIBUTED_MAP operation updates."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapDetails,
    Operation,
    OperationStatus,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.processors.base import (
    OperationProcessor,
)


if TYPE_CHECKING:
    import datetime

    from aws_durable_execution_sdk_python.lambda_service import DistributedMapOptions

    from aws_durable_execution_sdk_python_testing.observer import ExecutionNotifier


class DistributedMapProcessor(OperationProcessor):
    """Accept a DISTRIBUTED_MAP START as PENDING and start its run after the write."""

    def process(
        self,
        update: OperationUpdate,
        current_op: Operation | None,
        notifier: ExecutionNotifier,
        execution_arn: str,
        now: datetime.datetime,
    ) -> Operation:
        """Process DISTRIBUTED_MAP operation update."""
        # The validators accept only a START that carries options.
        options = cast("DistributedMapOptions", update.distributed_map_options)
        operation: Operation = Operation(
            operation_id=update.operation_id,
            parent_id=update.parent_id,
            name=update.name,
            start_timestamp=now,
            end_timestamp=None,
            operation_type=update.operation_type,
            status=OperationStatus.PENDING,
            sub_type=update.sub_type,
            # The operation is PENDING with empty details. Details are filled in when the run starts and ends.
            distributed_map_details=DistributedMapDetails(),
        )
        notifier.notify_distributed_map_started(
            execution_arn=execution_arn,
            operation_id=update.operation_id,
            options=options,
        )
        return operation
