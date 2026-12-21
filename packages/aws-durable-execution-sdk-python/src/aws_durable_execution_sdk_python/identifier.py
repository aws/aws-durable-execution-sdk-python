"""Operation identifier types for durable executions."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from aws_durable_execution_sdk_python.exceptions import (
    NonDeterministicExecutionError,
)
from aws_durable_execution_sdk_python.lambda_service import (
    Operation,
    OperationType,
)


@dataclass(frozen=True)
class OperationIdNamespace:
    """The operation-id namespace of one context.

    Maps a logical step position to its deterministic operation id.
    Pure: the same position always yields the same id, so ids can be
    derived concurrently and ahead of execution without mutating
    context state.
    """

    prefix: str | None = None
    # The un-hashed logical id of the owning operation. It differs from
    # ``prefix`` below the root, where ``prefix`` is a hashed operation id.
    # ``None`` means the logical id uses ``prefix``.
    logical_prefix: str | None = None

    def create_logical_id_for_step(self, step: int) -> str:
        """Return the un-hashed logical id for a counter position."""
        logical_prefix: str | None = (
            self.logical_prefix if self.logical_prefix is not None else self.prefix
        )
        return f"{logical_prefix}-{step}" if logical_prefix else str(step)

    def create_id_for_step(self, step: int) -> str:
        step_id: str = f"{self.prefix}-{step}" if self.prefix else str(step)
        return hashlib.blake2b(step_id.encode()).hexdigest()[:64]

    def _create_id_for_explicit_id(self, explicit_id: str) -> str:
        """Hash a caller-supplied logical id with the same hash as counter ids.

        A counter id is ``hash(f"{prefix}-{step}")``. An explicit id is already
        fully qualified by the caller, so it has no context prefix. The hash
        function and truncation are the same.
        """
        return hashlib.blake2b(explicit_id.encode()).hexdigest()[:64]


@dataclass(frozen=True)
class OperationIdentifier:
    """Operation identity with an explicit type independent of its subtype.

    ``sub_type`` is the subtype the operation records: the value of an
    ``OperationSubType`` member for an SDK operation, or the caller-defined
    string a step, a callback, or a child context was configured with.
    """

    operation_id: str
    sub_type: str
    parent_id: str | None = None
    name: str | None = None
    operation_type: OperationType = field(kw_only=True)

    @property
    def type(self) -> OperationType:
        return self.operation_type

    def validate_checkpoint(self, checkpoint: Operation | None) -> None:
        """Ensure replay history belongs to this operation before it is consumed."""
        if not isinstance(checkpoint, Operation):
            return

        expected_name = self.name or None
        checkpoint_name = checkpoint.name or None
        expected_parent_id = self.parent_id or None
        checkpoint_parent_id = checkpoint.parent_id or None
        mismatches: list[str] = []

        if checkpoint.operation_type is not self.type:
            mismatches.append(
                f"type checkpoint={checkpoint.operation_type.value!r} current={self.type.value!r}"
            )
        if checkpoint.sub_type != self.sub_type:
            mismatches.append(
                f"subtype checkpoint={checkpoint.sub_type!r} current={self.sub_type!r}"
            )
        if checkpoint_name != expected_name:
            mismatches.append(
                f"name checkpoint={checkpoint_name!r} current={expected_name!r}"
            )
        if checkpoint_parent_id != expected_parent_id:
            mismatches.append(
                f"parent_id checkpoint={checkpoint_parent_id!r} current={expected_parent_id!r}"
            )

        if mismatches:
            mismatch_details = ", ".join(mismatches)
            msg = (
                "Non-deterministic operation identity at "
                f"id={self.operation_id!r}: {mismatch_details}"
            )
            raise NonDeterministicExecutionError(msg, step_id=self.operation_id)
