"""Best-effort replay suppression for already-terminal STEP operations."""

from __future__ import annotations

from collections.abc import Mapping

from aws_durable_execution_sdk_python.plugin import (
    OperationInfo,
    OperationStatus,
    OperationType,
)


_TERMINAL_STEP_STATUSES = frozenset({OperationStatus.SUCCEEDED, OperationStatus.FAILED})


def preexisting_terminal_step_ids(
    operations: Mapping[str, OperationInfo],
) -> frozenset[str]:
    """Return STEP operation IDs already terminal on invocation entry.

    Best-effort suppression: STEP spans and attempt spans are not persisted in
    durable checkpoints, so suppressing an already-terminal STEP encountered via
    ``UpdatedOperationIds`` avoids reconstructing a cached span on Lambda retry
    while leaving non-STEP operations (WAIT, CALLBACK, CHAINED_INVOKE) and
    in-flight STEP retries unaffected.
    """
    return frozenset(
        operation_id
        for operation_id, operation in operations.items()
        if operation.operation_type is OperationType.STEP
        and operation.status in _TERMINAL_STEP_STATUSES
    )
