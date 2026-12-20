"""Blocking work a distributed map run does on its two pools.

Each pool task catches every exception its activity raises and reports it
as an ``InternalError``. The engine's preflight and chunk tasks do this,
and so does the batch task of ``call_group``. The pools store a task's
exception on a future nobody reads. So without the catch no event would
follow and the run would stay open.
"""

from __future__ import annotations

import functools
import hashlib
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING

from aws_durable_execution_sdk_python.lambda_service import ErrorObject

from aws_durable_execution_sdk_python_testing.dmap.events import PreflightDone
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    RESPONSE_SIZE_TOO_LARGE_ERROR_TYPE,
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallRejected,
    DistributedMapCallResult,
    DistributedMapCallServiceError,
    DistributedMapCallSucceeded,
    DistributedMapFunctions,
    FunctionCall,
    InvokeFailureCause,
    ResolvedFunction,
    function_not_found_message,
    to_call_result,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import (
    MAX_SYNC_INVOKE_INPUT_SIZE_BYTES,
    ChunkBuilder,
    ProcessorRequest,
    ReaderRequest,
    SourceItem,
)
from aws_durable_execution_sdk_python_testing.dmap.responses import (
    MAX_ITEMS_PER_PAGE,
    MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES,
    READER_FUNCTION_FAILED_PREFIX,
    READER_INVOCATION_FAILED_PREFIX,
    READER_RESPONSE_TOO_LARGE_PREFIX,
    BatchAttemptOutcome,
    FailureKind,
    ReaderPage,
    with_message_or_period,
)
from aws_durable_execution_sdk_python_testing.dmap.state import (
    BatchAttempt,
    DistributedMapErrorType,
    FunctionPreflight,
    TerminalCause,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidReaderResponseError,
    ItemTooLargeError,
)
from aws_durable_execution_sdk_python_testing.function_targets import (
    parse_function_target,
    payload_size_bytes,
)


if TYPE_CHECKING:
    from collections.abc import Callable
    from concurrent.futures import Executor, Future

    from aws_durable_execution_sdk_python.lambda_service import (
        DistributedMapFunctionResponseType,
    )

    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
        FunctionTarget,
    )


# A chunk starts no page call after this many real seconds.
READER_PAGE_WINDOW_SECONDS = 120
# The hex characters of a child execution name's hash.
CHILD_NAME_SUFFIX_LENGTH = 27
# Lambda's error type for a missing function.
FUNCTION_NOT_FOUND_ERROR_TYPE = "ResourceNotFoundException"
# Lambda's error for an invoke of a durable function by its bare name.
UNQUALIFIED_DURABLE_INVOKE_ERROR = ErrorObject(
    message="You cannot invoke a durable function using an unqualified ARN.",
    type="InvalidParameterValueException",
    data=None,
    stack_trace=None,
)
# Per-batch durable preflight errors.
PROCESSOR_REPLACED_ERROR = ErrorObject(
    message="The processor function was deleted and recreated after the distributed map run started.",
    type="ProcessorFunctionReplaced",
    data=None,
    stack_trace=None,
)
# A child name another execution holds.
DURABLE_EXECUTION_ALREADY_STARTED_ERROR_TYPE = "DurableExecutionAlreadyStartedException"
EXECUTION_ALREADY_STARTED_MESSAGE_FORMAT = "Execution already started: {holder_arn}"
PROCESSOR_NOT_DURABLE_ERROR = ErrorObject(
    message="The processor reference resolves to a function version that is not durable.",
    type="ProcessorNotDurable",
    data=None,
    stack_trace=None,
)


@dataclass(frozen=True)
class InternalError:
    """An activity raised. The event rule fails the run INTERNAL_ERROR."""

    exception: BaseException


def _resolve(
    functions: DistributedMapFunctions | None,
    function_name: str,
    account_id: str,
    region: str,
) -> tuple[FunctionPreflight, ResolvedFunction | None, ErrorObject | None]:
    # No adapter or an unknown function cannot be invoked, with Lambda's
    # error for a missing function. A durable function is reported as durable.
    target = parse_function_target(function_name)
    resolved = None if functions is None else functions.resolve(target)
    if resolved is None:
        error = _source_error(
            FUNCTION_NOT_FOUND_ERROR_TYPE,
            function_not_found_message(target, account_id, region),
        )
        return FunctionPreflight.NOT_INVOCABLE, None, error
    if resolved.config.is_durable:
        return FunctionPreflight.DURABLE, resolved, None
    return FunctionPreflight.READY, resolved, None


def run_preflight(
    activity_id: str,
    functions: DistributedMapFunctions | None,
    processor: str,
    reader: str | None,
    account_id: str,
    region: str,
) -> PreflightDone:
    """Resolve the processor and the reader once each, and return the event."""
    processor_preflight, resolved, processor_error = _resolve(
        functions, processor, account_id, region
    )
    reader_preflight, resolved_reader, reader_error = (
        (None, None, None)
        if reader is None
        else _resolve(functions, reader, account_id, region)
    )
    return PreflightDone(
        activity_id,
        processor=processor_preflight,
        reader=reader_preflight,
        resolved_processor=resolved,
        processor_error=processor_error,
        reader_error=reader_error,
        # Only a durable reader's page calls need its config.
        resolved_reader=resolved_reader
        if reader_preflight is FunctionPreflight.DURABLE
        else None,
    )


@dataclass(frozen=True)
class ReaderStart:
    """What the executor needs to start one page call's reader execution."""

    target: FunctionTarget
    config: FunctionConfig
    payload: str
    account_id: str


@dataclass(frozen=True)
class ReaderExecutionEnd:
    """A reader execution's terminal status, result and error."""

    status: str
    result: str | None
    error: ErrorObject | None


@dataclass(frozen=True)
class ChunkRequest:
    """Where one reader chunk resumes and how the chunk calls the reader."""

    reader_name: str
    run_arn: str
    account_id: str
    region: str
    parent_execution_arn: str
    reader_state: str | None
    next_item_index: int
    batch_size: int
    max_items_to_read: int
    stop_flag: threading.Event
    monotonic: Callable[[], float]
    request_size_target: int = MAX_SYNC_INVOKE_INPUT_SIZE_BYTES
    # A qualified durable reader's page calls each run one reader execution.
    # Both fields are set together, or neither.
    # ``run_reader`` returns None when the stop flag was set or the runner
    # is closing before the execution ended.
    durable_reader_config: FunctionConfig | None = None
    run_reader: (
        Callable[[ReaderStart, threading.Event], ReaderExecutionEnd | None] | None
    ) = None


@dataclass(frozen=True)
class ReaderPageFailure:
    """A failed page call that keeps the chunk's earlier pages.

    ``cause`` is None for a reader function error. An infrastructure
    error has a cause. ``error`` is the run error if the failure exhausts
    the retries, and None for an infrastructure error the service caused.
    """

    error: ErrorObject | None
    cause: InvokeFailureCause | None


@dataclass(frozen=True)
class ReaderChunk:
    """The pages one reader chunk kept, and the page failure that ended it, if any.

    ``reader_state`` is where the next chunk resumes. That is after the
    last kept page, or at the failed page. ``advanced`` is true when a page
    succeeded.
    """

    batches: list[list[SourceItem]]
    items_read: int
    reader_state: str | None
    max_items_per_page: int
    exhausted: bool
    advanced: bool
    failure: ReaderPageFailure | None = None


def read_chunk(
    functions: DistributedMapFunctions, request: ChunkRequest, ceiling: int
) -> ReaderChunk | TerminalCause:
    """Call the reader page by page for one chunk.

    The chunk ends at source exhaustion, when no more items fit, after
    the 120-second page window, when the stop flag is set, or at the
    first failure. It never sleeps. A retry is a later chunk.
    """
    builder = ChunkBuilder(
        next_item_index=request.next_item_index,
        batch_size=request.batch_size,
        max_items_to_read=request.max_items_to_read,
        run_arn=request.run_arn,
        request_size_target=request.request_size_target,
    )
    target = parse_function_target(request.reader_name)
    state = request.reader_state
    started = request.monotonic()
    advanced = False
    # A too-large response in this chunk keeps the ceiling from doubling.
    too_large_in_chunk = False

    def kept(
        *, exhausted: bool = False, failure: ReaderPageFailure | None = None
    ) -> ReaderChunk:
        return ReaderChunk(
            batches=builder.finish(),
            items_read=builder.items_read,
            reader_state=None if exhausted else state,
            max_items_per_page=ceiling,
            exhausted=exhausted,
            advanced=advanced,
            failure=failure,
        )

    while True:
        if request.stop_flag.is_set():
            return kept()
        requested = min(builder.items_that_fit(), ceiling)
        if requested == 0 or request.monotonic() - started > READER_PAGE_WINDOW_SECONDS:
            return kept()
        page_payload = ReaderRequest(request.run_arn, state, requested).to_json()
        result: DistributedMapCallResult
        if request.durable_reader_config is None or request.run_reader is None:
            raw = functions.call(
                FunctionCall(
                    target=target,
                    payload=page_payload,
                    account_id=request.account_id,
                    region=request.region,
                    parent_execution_arn=request.parent_execution_arn,
                )
            )
            result = to_call_result(raw, request.reader_name)
        else:
            end = request.run_reader(
                ReaderStart(
                    target,
                    request.durable_reader_config,
                    page_payload,
                    request.account_id,
                ),
                request.stop_flag,
            )
            if end is None:
                return kept()
            # Map the reader execution's end to a page call result.
            # Every status but SUCCEEDED is a reader function error that keeps
            # only the type and the message. STOPPED keeps no message.
            # Lambda answers a failed durable execution with FunctionError
            # Unhandled, so an error without a type is Unhandled.
            if end.status == "SUCCEEDED":
                result = DistributedMapCallSucceeded(payload=end.result)
            else:
                message = (
                    end.error.message
                    if end.status != "STOPPED" and end.error is not None
                    else None
                )
                error_type = (
                    end.error.type
                    if end.error is not None and end.error.type is not None
                    else "Unhandled"
                )
                result = DistributedMapCallFunctionError(
                    error=ErrorObject(
                        message=message, type=error_type, data=None, stack_trace=None
                    )
                )
        match result:
            case DistributedMapCallSucceeded(payload=payload):
                try:
                    page = ReaderPage.from_payload(payload, requested, state)
                    builder.append_page(page.items)
                except (InvalidReaderResponseError, ItemTooLargeError) as err:
                    return TerminalCause.source_failed(
                        _source_error(
                            DistributedMapErrorType.SOURCE_FAILED.value, err.message
                        )
                    )
                advanced = True
                # A page that fit its request and left room doubles the ceiling.
                if (
                    requested == ceiling
                    and not too_large_in_chunk
                    and payload is not None
                    and 2 * payload_size_bytes(payload)
                    <= MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES
                ):
                    ceiling = min(2 * ceiling, MAX_ITEMS_PER_PAGE)
                if page.next_state is None:
                    return kept(exhausted=True)
                state = page.next_state
            case DistributedMapCallFunctionError(error=error):
                if error.type != RESPONSE_SIZE_TOO_LARGE_ERROR_TYPE:
                    return kept(
                        failure=ReaderPageFailure(
                            ErrorObject(
                                message=f"{READER_FUNCTION_FAILED_PREFIX}{error.type}"
                                f"{with_message_or_period(error.message)}",
                                type=error.type,
                                data=error.data,
                                stack_trace=error.stack_trace,
                            ),
                            None,
                        )
                    )
                # A one-item page cannot shrink, so it fails the source.
                if requested == 1:
                    return TerminalCause.source_failed(
                        _source_error(
                            error.type,
                            READER_RESPONSE_TOO_LARGE_PREFIX
                            + with_message_or_period(error.message),
                        )
                    )
                # Halve the page size and call the same page again. The lower
                # ceiling persists.
                ceiling = requested // 2
                too_large_in_chunk = True
                continue
            case DistributedMapCallInfrastructureError(error=error, cause=cause):
                # The service's own failure carries no error.
                run_error = (
                    None
                    if cause is InvokeFailureCause.SERVICE
                    else _source_error(
                        error.type,
                        f"{READER_INVOCATION_FAILED_PREFIX}{error.type}"
                        f"{with_message_or_period(error.message)}",
                    )
                )
                return kept(failure=ReaderPageFailure(run_error, cause))
            case DistributedMapCallRejected(error=error):
                return TerminalCause.source_failed(
                    _source_error(
                        error.type,
                        f"{READER_INVOCATION_FAILED_PREFIX}{error.type}"
                        f"{with_message_or_period(error.message)}",
                    )
                )
            case DistributedMapCallServiceError():
                return TerminalCause(DistributedMapErrorType.INTERNAL_ERROR)


def _source_error(error_type: str | None, message: str | None) -> ErrorObject:
    return ErrorObject(message=message, type=error_type, data=None, stack_trace=None)


@dataclass(frozen=True)
class GroupCall:
    """What every batch task of one group needs to call the processor."""

    functions: DistributedMapFunctions
    processor_name: str
    run_arn: str
    account_id: str
    region: str
    parent_execution_arn: str
    response_types: list[DistributedMapFunctionResponseType] | None
    retain_output: bool
    durable: DurableGroupCall | None = None


@dataclass(frozen=True)
class ChildStart:
    """What the executor needs to start one durable batch's child execution."""

    target: FunctionTarget
    config: FunctionConfig
    execution_name: str
    payload: str
    account_id: str
    batch: int
    attempt: int


@dataclass(frozen=True)
class ChildStarted:
    """The batch's child launched. The batch stays in flight until it ends."""


@dataclass(frozen=True)
class ChildNameHeld:
    """Another execution of the processor holds the child's name."""

    holder_arn: str


# What the executor's child start returns. None is "not started".
ChildStartResult = ChildStarted | ChildNameHeld | None


# What one batch task returns. None is a durable batch's "not started"
# outcome. The task was cancelled, or its run or the runner closed before
# the child launched.
BatchResult = BatchAttemptOutcome | ChildStarted | InternalError | None


@dataclass(frozen=True)
class DurableGroupCall:
    """What a durable group's batch tasks need beyond ``GroupCall``.

    ``start_child`` returns ``ChildStarted``, ``ChildNameHeld``, or None
    when the child was not launched.
    """

    recorded: ResolvedFunction
    run_id: str
    name_prefix: str | None
    start_child: Callable[[ChildStart], ChildStartResult]


def child_execution_name(
    prefix: str | None, run_id: str, batch_seq: int, attempt: int
) -> str:
    """The prefix, or the run id, and a hash of the run id, batch and attempt."""
    digest = hashlib.sha256(f"{run_id}/{batch_seq}/{attempt}".encode()).hexdigest()
    return f"{prefix if prefix is not None else run_id}_{digest[:CHILD_NAME_SUFFIX_LENGTH]}"


class _GroupCollector:
    """Collects the outcomes of one group's batch tasks.

    The done callbacks run on several pool threads. So one lock guards
    the outcome insertion, the decrement and the test for zero.
    """

    def __init__(
        self,
        count: int,
        on_done: Callable[[dict[str, BatchResult]], None],
        *,
        durable: bool = False,
    ) -> None:
        self.durable = durable
        self.lock = threading.Lock()
        self.futures: list[Future[BatchResult]] = []
        self.outcomes: dict[str, BatchResult] = {}
        self.remaining = count
        self._on_done = on_done

    def done(self, attempt: BatchAttempt, future: Future[BatchResult]) -> None:
        finished: dict[str, BatchResult] | None = None
        with self.lock:
            if not future.cancelled():
                self.outcomes[attempt.attempt_id] = future.result()
            elif self.durable:
                # A cancelled durable task did not start its child.
                self.outcomes[attempt.attempt_id] = None
            self.remaining -= 1
            if self.remaining == 0:
                finished = dict(self.outcomes)
        # Exactly one callback brings the count to zero, so one GroupDone posts.
        if finished is not None:
            self._on_done(finished)


def call_group(
    call: GroupCall,
    attempts: list[BatchAttempt],
    pool: Executor,
    on_done: Callable[[dict[str, BatchResult]], None],
) -> _GroupCollector:
    """Submit one processor-pool task per batch and return the group's collector.

    The callback that records the last outcome calls ``on_done`` with
    every outcome, after it releases the lock. A cancelled plain task
    records nothing. A cancelled durable task records "not started",
    because its group stays open.
    """
    collector = _GroupCollector(
        len(attempts), on_done, durable=call.durable is not None
    )

    def call_batch(attempt: BatchAttempt) -> BatchResult:
        try:
            target = parse_function_target(call.processor_name)
            durable = call.durable
            if durable is None:
                raw = call.functions.call(
                    FunctionCall(
                        target=target,
                        payload=ProcessorRequest(call.run_arn, attempt.items).to_json(),
                        account_id=call.account_id,
                        region=call.region,
                        parent_execution_arn=call.parent_execution_arn,
                    )
                )
                return BatchAttemptOutcome.from_invocation(
                    attempt.items,
                    call.response_types,
                    to_call_result(raw, call.processor_name),
                    retain_output=call.retain_output,
                )
            # Per-batch preflight, then the child start.
            resolved = call.functions.resolve(target)
            if resolved is None:
                error = _source_error(
                    FUNCTION_NOT_FOUND_ERROR_TYPE,
                    function_not_found_message(target, call.account_id, call.region),
                )
                return BatchAttemptOutcome.all_failed(
                    attempt.items, error, FailureKind.CUSTOMER_TERMINAL
                )
            if resolved.identity is not durable.recorded.identity:
                return BatchAttemptOutcome.all_failed(
                    attempt.items,
                    PROCESSOR_REPLACED_ERROR,
                    FailureKind.CUSTOMER_TERMINAL,
                )
            if not resolved.config.is_durable:
                return BatchAttemptOutcome.all_failed(
                    attempt.items,
                    PROCESSOR_NOT_DURABLE_ERROR,
                    FailureKind.CUSTOMER_TERMINAL,
                )
            started = durable.start_child(
                ChildStart(
                    target=target,
                    config=resolved.config,
                    execution_name=child_execution_name(
                        durable.name_prefix,
                        durable.run_id,
                        attempt.batch_seq,
                        attempt.attempt,
                    ),
                    payload=ProcessorRequest(call.run_arn, attempt.items).to_json(),
                    account_id=call.account_id,
                    batch=attempt.batch_seq,
                    attempt=attempt.attempt,
                )
            )
            if isinstance(started, ChildNameHeld):
                # The batch never retries.
                error = _source_error(
                    DURABLE_EXECUTION_ALREADY_STARTED_ERROR_TYPE,
                    EXECUTION_ALREADY_STARTED_MESSAGE_FORMAT.format(
                        holder_arn=started.holder_arn
                    ),
                )
                return BatchAttemptOutcome.all_failed(
                    attempt.items, error, FailureKind.CUSTOMER_TERMINAL
                )
            return started
        except Exception as err:  # noqa: BLE001  # the outcome carries the error
            return InternalError(err)

    # The futures list is filled before StopInFlightWork can read it, because
    # it reads the list only on the run lane, after this returns.
    futures = [pool.submit(call_batch, attempt) for attempt in attempts]
    collector.futures.extend(futures)
    for attempt, future in zip(attempts, futures, strict=True):
        future.add_done_callback(functools.partial(collector.done, attempt))
    return collector
