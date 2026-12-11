"""The events posted to a distributed map run."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from aws_durable_execution_sdk_python.lambda_service import ErrorObject


if TYPE_CHECKING:
    from aws_durable_execution_sdk_python_testing.dmap.activities import (
        BatchResult,
        InternalError,
        ReaderChunk,
    )
    from aws_durable_execution_sdk_python_testing.dmap.invoker import (
        ResolvedFunction,
    )
    from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
    from aws_durable_execution_sdk_python_testing.dmap.state import (
        FunctionPreflight,
        TerminalCause,
    )


@dataclass(frozen=True)
class Start:
    pass


@dataclass(frozen=True)
class PreflightDone:
    """Preflight's outcome and Lambda error per function. ``error`` is set when preflight raised."""

    activity_id: str
    processor: FunctionPreflight | None = None
    reader: FunctionPreflight | None = None
    resolved_processor: ResolvedFunction | None = None
    processor_error: ErrorObject | None = None
    reader_error: ErrorObject | None = None
    error: InternalError | None = None
    resolved_reader: ResolvedFunction | None = None


@dataclass(frozen=True)
class InlineChunk:
    """The batches one INLINE chunk built."""

    batches: list[list[SourceItem]]
    items_read: int
    inline_offset: int
    exhausted: bool


@dataclass(frozen=True)
class ChunkDone:
    activity_id: str
    result: InlineChunk | ReaderChunk | TerminalCause | InternalError


@dataclass(frozen=True)
class GroupDone:
    activity_id: str
    outcomes: dict[str, BatchResult] = field(default_factory=dict)


@dataclass(frozen=True)
class RetryDue:
    timer_id: str


@dataclass(frozen=True)
class TimedOut:
    timer_id: str


@dataclass(frozen=True)
class DrainOver:
    timer_id: str


@dataclass(frozen=True)
class ParentEnded:
    pass


@dataclass(frozen=True)
class DurableBatchDone:
    """A durable batch's child ended. ``status`` is its execution status value."""

    batch: int
    attempt: int
    status: str
    output: str | None
    error: ErrorObject | None


@dataclass(frozen=True)
class ChildCompletionTimedOut:
    timer_id: str


Event = (
    Start
    | PreflightDone
    | ChunkDone
    | GroupDone
    | RetryDue
    | TimedOut
    | DrainOver
    | ParentEnded
    | DurableBatchDone
    | ChildCompletionTimedOut
)
