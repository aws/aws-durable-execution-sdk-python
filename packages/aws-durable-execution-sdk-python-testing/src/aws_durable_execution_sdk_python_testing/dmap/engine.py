"""The events of one distributed map run, their rules, and action execution.

One task on the run's lane applies the rule of every queued event to the
run state in one pass. It then calls ``schedule`` and carries out the
actions it returns. It calls ``schedule`` again only when an action asks
for it.
"""

from __future__ import annotations

import datetime
import json
import logging
import random
import secrets
import string
import time
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from aws_durable_execution_sdk_python.config import DistributedMapItemStatus
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapDetails,
    DistributedMapResultItem,
    ErrorObject,
    OperationStatus,
)

from aws_durable_execution_sdk_python_testing.dmap.activities import (
    ChildStart,
    ChildStarted,
    ChildStartResult,
    ChunkRequest,
    DurableGroupCall,
    GroupCall,
    UNQUALIFIED_DURABLE_INVOKE_ERROR,
    InternalError,
    ReaderChunk,
    ReaderExecutionEnd,
    ReaderPageFailure,
    ReaderStart,
    call_group,
    read_chunk,
    run_preflight,
)
from aws_durable_execution_sdk_python_testing.dmap.events import (
    ChildCompletionTimedOut,
    ChunkDone,
    DrainOver,
    DurableBatchDone,
    Event,
    GroupDone,
    InlineChunk,
    ParentEnded,
    PreflightDone,
    RetryDue,
    Start,
    TimedOut,
)
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallSucceeded,
    InvokeFailureCause,
)
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    MAX_RUN_DURATION_SECONDS,
    RetryPolicy,
    backoff_delay_seconds,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import (
    MAX_ASYNC_INVOKE_INPUT_SIZE_BYTES,
    MAX_SYNC_INVOKE_INPUT_SIZE_BYTES,
    ChunkBuilder,
)
from aws_durable_execution_sdk_python_testing.dmap.responses import (
    MAX_ITEMS_PER_PAGE,
    PROCESSOR_INVOCATION_FAILED_PREFIX,
    READER_INVOCATION_FAILED_PREFIX,
    SOURCE_READ_FAILED_ERROR,
    BatchAttemptOutcome,
    FailureKind,
    ItemSucceeded,
    error_members,
    with_message_or_period,
)
from aws_durable_execution_sdk_python_testing.dmap.actions import (
    Action,
    ArmChildCompletionTimer,
    ArmDrainTimer,
    ArmRetryTimer,
    ArmRunTimeout,
    BeginStop,
    Close,
    CloseDrainWindow,
    FailPendingRetries,
    StartChunk,
    StartGroup,
    StartPreflight,
    StopChunk,
    StopDurableChildren,
    StopInFlightWork,
    known_total,
    schedule,
    threshold_breached,
)
from aws_durable_execution_sdk_python_testing.dmap.state import (
    INLINE_RESULT_LIMIT_MESSAGE,
    ITEM_STOPPED_ERROR,
    BatchAttempt,
    DistributedMapErrorType,
    DistributedMapRunOutcome,
    DistributedMapState,
    FunctionPreflight,
    OpenChunk,
    OpenGroup,
    PreflightState,
    ReaderRetry,
    RunStatus,
    TerminalCause,
    TimerHandle,
)
from aws_durable_execution_sdk_python_testing.exceptions import ItemTooLargeError
from aws_durable_execution_sdk_python_testing.function_targets import (
    parse_function_target,
    payload_size_bytes,
)


if TYPE_CHECKING:
    import threading
    from collections.abc import Callable
    from concurrent.futures import Executor

    from aws_durable_execution_sdk_python_testing.clock import Clock
    from aws_durable_execution_sdk_python_testing.dmap.invoker import (
        DistributedMapFunctions,
    )
    from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
    from aws_durable_execution_sdk_python_testing.dmap.registry import InboxEntry
    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
    )


logger = logging.getLogger(__name__)

MAX_INLINE_RESULT_BYTES = 1_048_576
# A reader function error is retried this many more times.
READER_FUNCTION_ERROR_RETRIES = 2
# The reader's infrastructure retry budget, from its first such failure.
READER_INFRASTRUCTURE_BUDGET_SECONDS = 21_600
# The {"results":[]} envelope less one separator.
_INLINE_RESULT_ENVELOPE_BYTES = 13
DISTRIBUTED_MAP_RUN_ID_LENGTH: Final[int] = 24
_RUN_ID_ALPHABET: Final[str] = string.digits + string.ascii_lowercase
_RUN_ARN_SEPARATOR: Final[str] = "/distributed-map-run/"
# The stop error of a run whose parent ended.
PARENT_ENDED_ERROR_TYPE: Final[str] = "ParentExecutionEnded"
PARENT_ENDED_MESSAGE: Final[str] = (
    "The distributed map run stopped because its parent durable execution ended."
)
# The error of a run that timed out.
RUN_TIMED_OUT_ERROR_TYPE: Final[str] = "DistributedMapRunTimedOut"
RUN_TIMED_OUT_MESSAGE_FORMAT: Final[str] = (
    "The distributed map run timed out after {} seconds."
)
RUN_MAX_DURATION_REACHED_MESSAGE: Final[str] = (
    "The distributed map run timed out after reaching the account's maximum run "
    f"duration of {MAX_RUN_DURATION_SECONDS} seconds."
)
# RetryPolicy.can_retry compares datetimes. Own elapsed is measured in
# seconds, so it is placed on this fixed origin.
_ELAPSED_ORIGIN = datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)


@dataclass(frozen=True)
class DistributedMapRun:
    """A started map run and the parent identity its invocations carry."""

    execution_arn: str
    run_arn: str
    account_id: str
    started_at: datetime.datetime

    @classmethod
    def create(
        cls,
        *,
        execution_arn: str,
        parent_arn: str,
        account_id: str,
        started_at: datetime.datetime,
    ) -> DistributedMapRun:
        """Create a run whose ARN is ``parent_arn``, then ``/distributed-map-run/<id>``.

        ``execution_arn`` is the local execution's ARN, which the runner uses to find
        the execution. ``parent_arn`` is the same execution in durable execution ARN
        form, because the SDK rejects a run ARN whose parent has any other form.
        """
        return cls(
            execution_arn=execution_arn,
            run_arn=f"{parent_arn}{_RUN_ARN_SEPARATOR}{cls.new_run_id()}",
            account_id=account_id,
            started_at=started_at,
        )

    @staticmethod
    def new_run_id() -> str:
        """Generate a random 24-character ``[0-9a-z]`` map run id."""
        return "".join(
            secrets.choice(_RUN_ID_ALPHABET)
            for _ in range(DISTRIBUTED_MAP_RUN_ID_LENGTH)
        )

    @property
    def run_id(self) -> str:
        return self.run_arn.rpartition(_RUN_ARN_SEPARATOR)[2]


def _region(run: DistributedMapRun) -> str:
    # The run ARN starts with the parent's function ARN, which names the region.
    return run.run_arn.split(":")[3]


class DistributedMapEngine:
    """Applies one run's events on its lane and carries out ``schedule``'s actions.

    The keyword ports keep it free of the executor.
    The caller owns ``reader_pool`` and ``processor_pool``. The engine submits
    work to them and never shuts them down. Stopping a run cancels only that
    run's own queued calls.
    """

    def __init__(
        self,
        state: DistributedMapState,
        *,
        functions: DistributedMapFunctions | None,
        reader_pool: Executor,
        processor_pool: Executor,
        post: Callable[[Event], None],
        call_later: Callable[[float, Callable[[], None]], TimerHandle],
        clock: Clock,
        finish: Callable[[DistributedMapRunOutcome], None],
        remove: Callable[[], None],
        is_closing: Callable[[], bool] = lambda: False,
        rng: random.Random | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        start_child: Callable[[ChildStart], ChildStartResult] | None = None,
        run_reader: Callable[[ReaderStart, threading.Event], ReaderExecutionEnd | None]
        | None = None,
        stop_child: Callable[[str, ErrorObject], None] = lambda _arn, _error: None,
        run_children: Callable[[], list[str]] = list,
        remove_children: Callable[[], list[str]] = list,
    ) -> None:
        self.state = state
        self._functions = functions
        self._reader_pool = reader_pool
        self._processor_pool = processor_pool
        self._post = post
        self._call_later = call_later
        self._clock = clock
        self._finish = finish
        self._remove = remove
        self._is_closing = is_closing
        self._rng = rng or random.Random()  # noqa: S311 - backoff jitter only
        self._monotonic = monotonic
        self._start_child = start_child
        self._run_reader = run_reader
        self._stop_child = stop_child
        self._run_children = run_children
        self._remove_children = remove_children

    # region Lane task

    def handle(self, entries: list[InboxEntry]) -> None:
        """Apply every entry's rule, then call ``schedule`` and carry out its actions."""
        state = self.state
        if self._is_closing() or state.closed:
            return
        try:
            applied = False
            for event in self._pass_events(entries):
                # A late event of a closed run is dropped.
                if state.closed:
                    continue
                applied = True
                match event:
                    case Start():
                        state.start_monotonic = self._monotonic()
                    case PreflightDone():
                        if (
                            state.preflight is not PreflightState.OPEN
                            or state.preflight_activity_id != event.activity_id
                        ):
                            continue
                        state.preflight = PreflightState.DONE
                        state.preflight_activity_id = None
                        state.preflight_future = None
                        if event.error is not None:
                            self._log_internal_error("preflight", event.error)
                            self._begin_stop(
                                RunStatus.FAILED, DistributedMapErrorType.INTERNAL_ERROR
                            )
                            continue
                        state.resolved_processor = event.resolved_processor
                        state.processor_preflight = event.processor
                        state.reader_preflight = event.reader
                        state.resolved_reader = event.resolved_reader
                        reader_config = state.options.source.reader_config
                        # Lambda rejects an unqualified invoke of a durable function.
                        # A qualified durable reader reads.
                        reader_error = (
                            UNQUALIFIED_DURABLE_INVOKE_ERROR
                            if event.reader is FunctionPreflight.DURABLE
                            and (
                                reader_config is None
                                or parse_function_target(
                                    reader_config.function_name
                                ).qualifier
                                is None
                            )
                            else event.reader_error
                        )
                        # The processor's outcome wins over the reader's.
                        if event.processor_error is not None:
                            logger.warning(
                                "Distributed map processor %s is not a function this "
                                "runner can invoke. The run fails with "
                                "ProcessorInvocationFailed.",
                                state.options.processor.function_name,
                            )
                            self._begin_stop(
                                RunStatus.FAILED,
                                DistributedMapErrorType.PROCESSOR_FAILED,
                                f"{PROCESSOR_INVOCATION_FAILED_PREFIX}"
                                f"{event.processor_error.type}"
                                f"{with_message_or_period(event.processor_error.message)}",
                            )
                        elif reader_error is not None:
                            self._begin_stop(
                                RunStatus.FAILED,
                                DistributedMapErrorType.SOURCE_FAILED,
                                f"{READER_INVOCATION_FAILED_PREFIX}{reader_error.type}"
                                f"{with_message_or_period(reader_error.message)}",
                            )
                        else:
                            state.preflight_passed = True
                    case ChunkDone():
                        if (
                            state.chunk is None
                            or state.chunk.activity_id != event.activity_id
                        ):
                            continue
                        state.chunk = None
                        chunk = event.result
                        if isinstance(chunk, InternalError):
                            self._log_internal_error("chunk", chunk)
                            self._begin_stop(
                                RunStatus.FAILED, DistributedMapErrorType.INTERNAL_ERROR
                            )
                            continue
                        if isinstance(chunk, TerminalCause):
                            self._begin_stop(
                                RunStatus.FAILED,
                                chunk.error_type,
                                chunk.message,
                                data=chunk.data,
                                stack_trace=chunk.stack_trace,
                            )
                            continue
                        if isinstance(chunk, ReaderChunk) and chunk.advanced:
                            # The retry record belongs to one page, so a
                            # page that succeeded clears it. The kept pages count,
                            # failure or not.
                            state.reader_retry = None
                        # Each new batch gets the next batch_seq in source order.
                        for items in chunk.batches:
                            state.prepared.append((state.next_batch_seq, items))
                            state.next_batch_seq += 1
                        state.items_read += chunk.items_read
                        if isinstance(chunk, InlineChunk):
                            state.inline_offset = chunk.inline_offset
                        else:
                            state.reader_state = chunk.reader_state
                            state.max_items_per_page = chunk.max_items_per_page
                        state.source_exhausted = chunk.exhausted
                        if (
                            not chunk.exhausted
                            and state.items_read == state.limits.max_items_to_read
                        ):
                            state.item_limit_reached = True
                        if isinstance(chunk, ReaderChunk) and chunk.failure is not None:
                            self._retry_or_fail_reader(chunk.failure)
                    case GroupDone():
                        group = state.groups.pop(event.activity_id, None)
                        if group is None:
                            continue
                        internal: InternalError | None = None
                        cancelled = False
                        in_flight = {
                            attempt.attempt_id: state.in_flight.pop(
                                attempt.attempt_id, None
                            )
                            for attempt in group.attempts
                        }
                        for attempt in group.attempts:
                            outcome = event.outcomes.get(attempt.attempt_id)
                            if isinstance(outcome, ChildStarted):
                                # The batch stays in flight until its DurableBatchDone.
                                # A child that already ended was applied then, so its
                                # start is ignored.
                                if in_flight[attempt.attempt_id] is not None:
                                    state.in_flight[attempt.attempt_id] = attempt
                                continue
                            if isinstance(outcome, InternalError):
                                internal = internal or outcome
                                continue
                            if attempt.attempt_id in event.outcomes and outcome is None:
                                # The drain's FailPendingRetries resolves a durable task
                                # that did not start its child.
                                state.retries.append(attempt)
                                continue
                            if outcome is None:
                                # A missing plain outcome means the pool cancelled
                                # the task.
                                logger.error(
                                    "Distributed map run %s processor call was cancelled",
                                    state.run.run_arn,
                                )
                                cancelled = True
                                continue
                            self._apply_batch_outcome(attempt, outcome)
                        if internal is not None:
                            self._log_internal_error("processor call", internal)
                        if internal is not None or cancelled:
                            self._begin_stop(
                                RunStatus.FAILED, DistributedMapErrorType.INTERNAL_ERROR
                            )
                    case RetryDue():
                        armed = state.retry_timer_ready_ats.pop(event.timer_id, None)
                        state.timers.pop(event.timer_id, None)
                        if armed is not None and state.skip_backoffs:
                            self._raise_run_timeline(armed[1])
                    case TimedOut():
                        if event.timer_id == state.run_timeout_timer_id:
                            self._apply_timed_out()
                    case DrainOver():
                        if (
                            event.timer_id != state.drain_timer_id
                            or state.drain_window_closed
                        ):
                            continue
                        state.timers.pop(event.timer_id, None)
                        state.drain_window_closed = True
                    case ParentEnded():
                        state.parent_ended = True
                        # A parent end checks the threshold first.
                        if threshold_breached(state):
                            self._begin_stop(
                                RunStatus.FAILED,
                                DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
                                state.tolerance.breach_message(
                                    succeeded=state.succeeded,
                                    failed=state.failed,
                                    known_total=known_total(state),
                                ),
                            )
                        self._begin_stop(
                            RunStatus.STOPPED,
                            PARENT_ENDED_ERROR_TYPE,
                            PARENT_ENDED_MESSAGE,
                        )
                    case DurableBatchDone():
                        done_attempt = next(
                            (
                                a
                                for a in state.in_flight.values()
                                if a.batch_seq == event.batch
                                and a.attempt == event.attempt
                            ),
                            None,
                        )
                        if done_attempt is None:
                            continue
                        # The batch's slot frees with its child.
                        del state.in_flight[done_attempt.attempt_id]
                        # Map the child's terminal state.
                        if event.status == "SUCCEEDED":
                            child_outcome = BatchAttemptOutcome.from_invocation(
                                done_attempt.items,
                                state.options.processor.function_response_types,
                                DistributedMapCallSucceeded(event.output),
                                retain_output=state.limits.inline_results,
                            )
                        elif event.status == "STOPPED":
                            # A stopped child is never retried.
                            child_outcome = BatchAttemptOutcome.all_failed(
                                done_attempt.items,
                                event.error,
                                FailureKind.CUSTOMER_TERMINAL,
                            )
                        else:
                            # FAILED or TIMED_OUT is a function error.
                            child_outcome = BatchAttemptOutcome.all_failed(
                                done_attempt.items, event.error, FailureKind.FUNCTION
                            )
                        self._apply_batch_outcome(done_attempt, child_outcome)
                        # After the drain window, a stopped child was stopped by the
                        # drain, so the stop failed its items.
                        if event.status == "STOPPED" and state.drain_window_closed:
                            state.stop_failed_item = True
                    case ChildCompletionTimedOut():
                        if event.timer_id != state.child_completion_timer_id:
                            continue
                        state.child_completion_timer_id = None
                        state.timers.pop(event.timer_id, None)
                        self._fail_waiting_durable_attempts()
                        # A later completion of these children posts nothing.
                        self._remove_children()
                    case _:
                        msg = f"Unknown distributed map event {event!r}"
                        raise TypeError(msg)
            if applied:
                self._schedule_and_carry_out()
        except Exception:  # noqa: BLE001  # a defect closes the run as FAILED
            if state.closed:
                logger.exception(
                    "Distributed map run %s failed after it closed", state.run.run_arn
                )
                return
            logger.exception(
                "Distributed map run %s failed. Closing it.", state.run.run_arn
            )
            self._forced_close()

    def _pass_events(self, entries: list[InboxEntry]) -> list[Event]:
        """The pass's events, with a ``TimedOut`` before the first late entry.

        An entry posted at or past the run timeout applies to a timed-out
        run, though the real timer's own ``TimedOut`` has not arrived yet.
        That later ``TimedOut`` is dropped, because the
        timeout rule cleared the timer id.
        """
        state = self.state
        events: list[Event] = []
        inserted = False
        for entry in entries:
            if (
                not inserted
                and not state.timed_out
                and state.run_timeout_timer_id is not None
                and state.run_timeout_seconds is not None
                and entry.point >= state.run_timeout_seconds
            ):
                events.append(TimedOut(state.run_timeout_timer_id))
                inserted = True
            events.append(entry.event)
        return events

    def _forced_close(self) -> None:
        # The state may be inconsistent, so the stop status precedence does not
        # apply and schedule is not called again.
        state = self.state
        state.status = RunStatus.FAILED
        state.cause = TerminalCause.failed(DistributedMapErrorType.INTERNAL_ERROR)
        try:
            self._stop_in_flight_work()
            # Every durable attempt still in flight fails. The links stay, and
            # Close stops the linked children.
            self._fail_waiting_durable_attempts()
        except Exception:  # noqa: BLE001  # the run still closes
            logger.exception(
                "Distributed map run %s could not stop its in-flight work",
                state.run.run_arn,
            )
        self._close(OperationStatus.FAILED)

    def _schedule_and_carry_out(self) -> None:
        while not self.state.closed:
            again = False
            for action in schedule(self.state, self._clock.now()):
                timed_out = self.state.timed_out
                again = self._carry_out(action) or again
                if self.state.closed:
                    return
                if self.state.timed_out and not timed_out:
                    # A raise to a late retry applied the timeout. A stopping run
                    # starts no work, so the rest of this list is not carried out.
                    again = True
                    break
            if not again:
                return

    # endregion Lane task

    # region Rules

    def _retry_or_fail_reader(self, failure: ReaderPageFailure) -> None:
        """Retry the reader after a page failure, or fail the run once retries are exhausted."""
        state = self.state
        if state.stopping:
            # A stopping run reads nothing more, so it keeps no retry.
            state.reader_retry = None
            return
        previous = state.reader_retry or ReaderRetry()
        function_error = failure.cause is None
        attempt = previous.attempt + 1
        function_errors = previous.function_errors + (1 if function_error else 0)
        delay = backoff_delay_seconds(attempt, self._rng)
        first = previous.first_infrastructure_failure_monotonic
        if function_error:
            # A function error does not start the infrastructure budget.
            exhausted = function_errors > READER_FUNCTION_ERROR_RETRIES
        else:
            now_monotonic = self._monotonic()
            if first is None:
                first = now_monotonic
            # The budget is measured at the next ready time.
            own_elapsed = now_monotonic - first + previous.skipped_seconds + delay
            exhausted = own_elapsed >= READER_INFRASTRUCTURE_BUDGET_SECONDS
        # Only backoffs inside the infrastructure budget add skipped time.
        skipped = previous.skipped_seconds + (
            delay if state.skip_backoffs and first is not None else 0
        )
        if not exhausted:
            state.reader_retry = ReaderRetry(
                attempt=attempt,
                function_errors=function_errors,
                first_infrastructure_failure_monotonic=first,
                skipped_seconds=skipped,
                ready_at=RetryPolicy.whole_seconds(self._clock.now())
                + datetime.timedelta(seconds=delay),
                ready_point=self.run_point() + delay,
            )
            return
        state.reader_retry = None
        # The failure that exhausted the budget decides the reason.
        if failure.cause is InvokeFailureCause.SERVICE:
            self._begin_stop(RunStatus.FAILED, DistributedMapErrorType.INTERNAL_ERROR)
            return
        error = failure.error or SOURCE_READ_FAILED_ERROR
        self._begin_stop(
            RunStatus.FAILED,
            DistributedMapErrorType.SOURCE_FAILED,
            error.message,
            data=error.data,
            stack_trace=error.stack_trace,
        )

    def _apply_batch_outcome(
        self, attempt: BatchAttempt, outcome: BatchAttemptOutcome
    ) -> None:
        if outcome.failure_kind is FailureKind.SERVICE_TERMINAL:
            # The batch's items keep no outcome.
            self._begin_stop(RunStatus.FAILED, DistributedMapErrorType.INTERNAL_ERROR)
            return
        self._apply_attempt_outcome(attempt, outcome)

    def _apply_attempt_outcome(
        self, attempt: BatchAttempt, outcome: BatchAttemptOutcome
    ) -> None:
        state = self.state
        failed: list[tuple[SourceItem, ErrorObject | None]] = []
        for item, item_outcome in zip(attempt.items, outcome.outcomes, strict=True):
            if isinstance(item_outcome, ItemSucceeded):
                state.succeeded += 1
                self._retain_result(
                    DistributedMapResultItem(
                        item_id=item.item_id,
                        status=DistributedMapItemStatus.SUCCEEDED,
                        output=item_outcome.output,
                    ),
                    item.index,
                )
            else:
                failed.append((item, item_outcome.error))
        if not failed:
            return
        kind = outcome.failure_kind
        delay = backoff_delay_seconds(attempt.attempt, self._rng)
        now_monotonic = self._monotonic()
        first_failure = (
            now_monotonic
            if attempt.first_failure_monotonic is None
            else attempt.first_failure_monotonic
        )
        # The batch's own elapsed time at the next ready time is the sum of
        # real time since its first failure, its earlier skipped backoffs,
        # and this backoff.
        own_elapsed = now_monotonic - first_failure + attempt.skipped_seconds + delay
        failed_attempts = attempt.failed_attempts + (
            0 if kind is FailureKind.INFRASTRUCTURE else 1
        )
        allowed = (
            kind is not FailureKind.CUSTOMER_TERMINAL
            and state.retry_policy.can_retry(
                failed_attempts,
                _ELAPSED_ORIGIN,
                _ELAPSED_ORIGIN + datetime.timedelta(seconds=own_elapsed),
            )
        )
        if allowed:
            state.retries.append(
                BatchAttempt(
                    items=[item for item, _ in failed],
                    ready_at=RetryPolicy.whole_seconds(self._clock.now())
                    + datetime.timedelta(seconds=delay),
                    attempt=attempt.attempt + 1,
                    failed_attempts=failed_attempts,
                    first_failure_monotonic=first_failure,
                    # In real mode the wait is real, so monotonic time counts it.
                    skipped_seconds=attempt.skipped_seconds
                    + (delay if state.skip_backoffs else 0),
                    earlier_errors=tuple(error for _, error in failed),
                    batch_seq=attempt.batch_seq,
                    # Where the retry starts on the run timeline.
                    # clock.now() can already be past ready_at.
                    ready_point=self.run_point() + delay,
                )
            )
            return
        for item, error in failed:
            self._record_failure(item, error)

    # endregion Rules

    # region Stop and item outcomes

    def _begin_stop(
        self,
        status: RunStatus,
        reason: DistributedMapErrorType | str | None,
        message: str | None = None,
        *,
        data: str | None = None,
        stack_trace: list[str] | None = None,
    ) -> bool:
        """Set the status the run will close with. The run drains before it closes.

        A later stop can only replace STOPPED with TIMED_OUT or FAILED, or
        TIMED_OUT with FAILED. True when the status changed.
        """
        state = self.state
        if state.stopping and status.rank <= state.status.rank:
            return False
        state.status = status
        if reason is None:
            state.cause = TerminalCause()
        elif status is RunStatus.FAILED:
            state.cause = TerminalCause.failed(
                reason, message, data=data, stack_trace=stack_trace
            )
        else:
            state.cause = TerminalCause(reason, message)
        return True

    def _apply_timed_out(self) -> None:
        """Forget the run timer, check the threshold and stop the run TIMED_OUT."""
        state = self.state
        if state.run_timeout_timer_id is not None:
            handle = state.timers.pop(state.run_timeout_timer_id, None)
            if handle is not None:
                handle.cancel()
        state.run_timeout_timer_id = None
        state.timed_out = True
        # The threshold applies before the timeout acts.
        if threshold_breached(state):
            self._begin_stop(
                RunStatus.FAILED,
                DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
                state.tolerance.breach_message(
                    succeeded=state.succeeded,
                    failed=state.failed,
                    known_total=known_total(state),
                ),
            )
        # The service reports the maximum when the timeout equals it.
        self._begin_stop(
            RunStatus.TIMED_OUT,
            RUN_TIMED_OUT_ERROR_TYPE,
            RUN_MAX_DURATION_REACHED_MESSAGE
            if state.run_timeout_seconds == MAX_RUN_DURATION_SECONDS
            else RUN_TIMED_OUT_MESSAGE_FORMAT.format(state.run_timeout_seconds),
        )

    def _record_failure(self, item: SourceItem, error: ErrorObject | None) -> None:
        self.state.failed += 1
        self._retain_result(
            DistributedMapResultItem(
                item_id=item.item_id,
                status=DistributedMapItemStatus.FAILED,
                error=error,
            ),
            item.index,
        )

    def _fail_for_stop(self, item: SourceItem, error: ErrorObject | None) -> None:
        self.state.stop_failed_item = True
        self._record_failure(item, error)

    def _retain_result(self, entry: DistributedMapResultItem, index: int) -> None:
        state = self.state
        if not state.limits.inline_results or state.inline_limit_exceeded:
            return
        size = inline_result_size_bytes(entry)
        if (
            _INLINE_RESULT_ENVELOPE_BYTES + state.results_bytes + size
            > MAX_INLINE_RESULT_BYTES
        ):
            # Past the limit the run has no results. A stopping
            # run keeps its status and reason.
            state.inline_limit_exceeded = True
            state.results.clear()
            if not state.stopping:
                self._begin_stop(
                    RunStatus.FAILED,
                    DistributedMapErrorType.INLINE_RESULT_LIMIT_EXCEEDED,
                    INLINE_RESULT_LIMIT_MESSAGE,
                )
            return
        state.results_bytes += size
        state.results.append((index, entry))

    # endregion Stop and item outcomes

    # region Actions

    def _carry_out(self, action: Action) -> bool:
        """Carry out ``action``. True when ``schedule`` must be called again."""
        state = self.state
        match action:
            case BeginStop(status=status, reason=reason, message=message):
                return self._begin_stop(status, reason, message)
            case Close(status=status):
                self._close(status)
                return False
            case FailPendingRetries():
                # A pending retry that ran before fails its items with the errors
                # of that earlier attempt.
                retries, state.retries = state.retries, []
                for pending in retries:
                    # A pending first attempt leaves its items with no outcome.
                    if pending.earlier_errors is None:
                        continue
                    for item, error in zip(
                        pending.items, pending.earlier_errors, strict=True
                    ):
                        self._fail_for_stop(item, error)
                state.drain_initialized = True
                return True
            case StopChunk():
                chunk = state.chunk
                if chunk is None:
                    return False
                if chunk.future is not None and chunk.future.cancel():
                    state.chunk = None
                    return True
                chunk.stop_flag.set()
                return False
            case CloseDrainWindow():
                # An armed drain timer stays armed. DrainOver drops its event
                # and Close cancels it.
                state.drain_window_closed = True
                return True
            case ArmDrainTimer(seconds=seconds):
                timer_id = uuid.uuid4().hex
                state.drain_timer_id = timer_id
                state.timers[timer_id] = self._call_later(
                    seconds, lambda: self._post(DrainOver(timer_id))
                )
                return False
            case StopInFlightWork():
                self._stop_in_flight_work()
                return True
            case StopDurableChildren():
                # The links stay, so each child's completion posts DurableBatchDone.
                for child_arn in self._run_children():
                    self._stop_child(child_arn, ITEM_STOPPED_ERROR)
                state.children_stopped = True
                return False
            case ArmChildCompletionTimer(seconds=seconds):
                # A real timer. A skipped one would fail a stopped child's
                # items before its stop applied.
                timer_id = uuid.uuid4().hex
                state.child_completion_timer_id = timer_id
                state.timers[timer_id] = self._call_later(
                    seconds, lambda: self._post(ChildCompletionTimedOut(timer_id))
                )
                return False
            case ArmRunTimeout(seconds=seconds):
                state.run_timeout_seconds = seconds
                self._arm_run_timeout()
                return False
            case StartPreflight():
                preflight_id = uuid.uuid4().hex
                state.preflight = PreflightState.OPEN
                state.preflight_activity_id = preflight_id
                processor = state.options.processor.function_name
                preflight_reader = state.options.source.reader_config
                reader_name = (
                    preflight_reader.function_name
                    if preflight_reader is not None
                    else None
                )
                preflight_functions = self._functions
                preflight_account_id = state.run.account_id
                preflight_region = _region(state.run)

                def preflight_task() -> None:
                    done: PreflightDone
                    try:
                        done = run_preflight(
                            preflight_id,
                            preflight_functions,
                            processor,
                            reader_name,
                            preflight_account_id,
                            preflight_region,
                        )
                    except Exception as err:  # noqa: BLE001  # the event carries the error
                        done = PreflightDone(preflight_id, error=InternalError(err))
                    self._post(done)

                state.preflight_future = self._reader_pool.submit(preflight_task)
                return False
            case StartChunk():
                retry = state.reader_retry
                if (
                    state.skip_backoffs
                    and retry is not None
                    and retry.ready_point is not None
                    and self._raise_run_timeline(retry.ready_point)
                ):
                    # The run timed out before the reader retry's ready point.
                    return True
                chunk_id = uuid.uuid4().hex
                open_chunk = OpenChunk(chunk_id)
                state.chunk = open_chunk
                inline = state.options.source.inline_source_config
                if inline is not None:
                    # An INLINE chunk is built in this task and applied by a later
                    # one, so a queued stop or timeout runs between two chunks.
                    inline_result: InlineChunk | TerminalCause
                    builder = ChunkBuilder(
                        next_item_index=state.items_read,
                        batch_size=state.limits.batch_size,
                        max_items_to_read=state.limits.max_items_to_read,
                        run_arn=state.run.run_arn,
                        request_size_target=self._request_size_target(),
                    )
                    offset = state.inline_offset
                    try:
                        while offset < len(inline.items):
                            if not builder.append_item(inline.items[offset]):
                                break
                            offset += 1
                    except ItemTooLargeError as err:
                        inline_result = TerminalCause(
                            DistributedMapErrorType.SOURCE_FAILED, err.message
                        )
                    else:
                        inline_result = InlineChunk(
                            batches=builder.finish(),
                            items_read=builder.items_read,
                            inline_offset=offset,
                            exhausted=offset == len(inline.items),
                        )
                    self._post(ChunkDone(chunk_id, inline_result))
                    return False
                chunk_functions = self._functions
                chunk_reader = state.options.source.reader_config
                if chunk_functions is None or chunk_reader is None:
                    # Checkpoint validation rejects S3, and preflight fails a run
                    # without an adapter. So this is a runner defect.
                    msg = (
                        "A reader chunk started without a reader or a function adapter"
                    )
                    raise RuntimeError(msg)
                durable_reader_config: FunctionConfig | None = None
                if state.reader_preflight is FunctionPreflight.DURABLE:
                    recorded_reader = state.resolved_reader
                    if recorded_reader is None or self._run_reader is None:
                        # Preflight records a durable reader's resolution, and the
                        # executor always gives a reader runner. So this is a
                        # runner defect.
                        msg = "A durable reader chunk started without a recorded reader or a reader runner"
                        raise RuntimeError(msg)
                    durable_reader_config = recorded_reader.config
                request = ChunkRequest(
                    reader_name=chunk_reader.function_name,
                    run_arn=state.run.run_arn,
                    account_id=state.run.account_id,
                    region=_region(state.run),
                    parent_execution_arn=state.run.execution_arn,
                    reader_state=state.reader_state,
                    next_item_index=state.items_read,
                    batch_size=state.limits.batch_size,
                    max_items_to_read=state.limits.max_items_to_read,
                    stop_flag=open_chunk.stop_flag,
                    monotonic=self._monotonic,
                    request_size_target=self._request_size_target(),
                    durable_reader_config=durable_reader_config,
                    run_reader=self._run_reader
                    if durable_reader_config is not None
                    else None,
                )
                ceiling = (
                    MAX_ITEMS_PER_PAGE
                    if state.max_items_per_page is None
                    else state.max_items_per_page
                )

                def chunk_task() -> None:
                    result: ReaderChunk | TerminalCause | InternalError
                    try:
                        result = read_chunk(chunk_functions, request, ceiling)
                    except Exception as err:  # noqa: BLE001  # the event carries the error
                        result = InternalError(err)
                    self._post(ChunkDone(chunk_id, result))

                open_chunk.future = self._reader_pool.submit(chunk_task)
                return False
            case StartGroup(attempts=attempts):
                return self._carry_out_start_group(list(attempts))
            case ArmRetryTimer(ready_at=ready_at):
                timer_id = uuid.uuid4().hex
                state.retry_timer_ready_ats[timer_id] = (
                    ready_at,
                    self._ready_point(ready_at),
                )
                # A backoff is a customer delay, so it uses the skippable clock.
                delay = self._clock.arm(ready_at)
                state.timers[timer_id] = self._call_later(
                    delay, lambda: self._post(RetryDue(timer_id))
                )
                return False
        msg = f"Unknown distributed map action {action!r}"
        raise TypeError(msg)

    def _carry_out_start_group(self, attempts: list[BatchAttempt]) -> bool:
        """Start a group. In skip mode, first raise the run timeline for its retries.

        A late retry has its ready point at or past the run timeout. It stays
        pending, and the raise to it applies the timeout.
        Returns True when the status changed.
        """
        state = self.state
        if not state.skip_backoffs:
            self._start_group(attempts)
            return False
        status = state.status
        timeout = state.run_timeout_seconds
        points = {
            a.attempt_id: a.ready_point
            for a in attempts
            if a.attempt > 1 and a.ready_point is not None
        }
        late = {i for i, p in points.items() if timeout is not None and p >= timeout}
        on_time = [a for a in attempts if a.attempt_id not in late]
        if on_time_points := [p for i, p in points.items() if i not in late]:
            self._raise_run_timeline(max(on_time_points))
        if on_time:
            self._start_group(on_time)
        if late:
            self._raise_run_timeline(min(points[i] for i in late))
        return state.status is not status

    def _ready_point(self, ready_at: datetime.datetime) -> float:
        """The smallest recorded ready point of the pending retries ready at ``ready_at``."""
        state = self.state
        points = [
            retry.ready_point
            for retry in state.retries
            if retry.ready_at == ready_at and retry.ready_point is not None
        ]
        reader = state.reader_retry
        if (
            reader is not None
            and reader.ready_at == ready_at
            and reader.ready_point is not None
        ):
            points.append(reader.ready_point)
        if not points:
            msg = "A retry timer was armed for no pending retry"
            raise RuntimeError(msg)
        return min(points)

    def run_point(self) -> float:
        """The run timeline now, which is real time since Start plus ``run_skipped``.

        Posts read it from other threads without a lock. Each field read is
        one attribute load, so a post sees the point before or after a raise.
        """
        state = self.state
        if state.start_monotonic is None:
            return 0.0
        return self._monotonic() - state.start_monotonic + state.run_skipped

    def _arm_run_timeout(self) -> None:
        """Arm the real run-timeout timer for what is left of the run timeline.

        It is a real timer, not ``clock.arm``. In skip mode ``clock.arm``
        would fire at once and move the runner's clock by the timeout.
        """
        state = self.state
        if state.run_timeout_seconds is None:
            return
        if state.run_timeout_timer_id is not None:
            handle = state.timers.pop(state.run_timeout_timer_id, None)
            if handle is not None:
                handle.cancel()
        timer_id = uuid.uuid4().hex
        state.run_timeout_timer_id = timer_id
        remaining = max(0.0, state.run_timeout_seconds - self.run_point())
        state.timers[timer_id] = self._call_later(
            remaining, lambda: self._post(TimedOut(timer_id))
        )

    def _raise_run_timeline(self, ready_point: float) -> bool:
        """In skip mode, move the run timeline to a retry's ready point.

        The ``max`` counts backoffs that overlap on the run timeline once.
        A raise that reaches the run timeout applies the timeout rule and
        returns True. Any other growth re-arms the run-timeout timer while
        the run has not timed out.
        """
        state = self.state
        if state.start_monotonic is None:
            return False
        real_since_start = self._monotonic() - state.start_monotonic
        raised = max(state.run_skipped, ready_point - real_since_start)
        if raised <= state.run_skipped:
            return False
        state.run_skipped = raised
        if (
            not state.timed_out
            and state.run_timeout_seconds is not None
            and self.run_point() >= state.run_timeout_seconds
        ):
            self._apply_timed_out()
            return True
        if not state.timed_out:
            self._arm_run_timeout()
        return False

    def _stop_in_flight_work(self) -> None:
        state = self.state
        for group in list(state.groups.values()):
            collector = group.collector
            # cancel() runs the task's done callback, which takes the collector lock.
            for future in collector.futures:
                future.cancel()
            if collector.durable:
                # A cancelled durable task records "not started". The group
                # stays open until its last running task finishes.
                continue
            del state.groups[group.activity_id]
            for attempt, future in zip(group.attempts, collector.futures, strict=True):
                # A finished future holds its result before its done callback
                # records it, so the result is read from the future.
                outcome = (
                    future.result()
                    if future.done() and not future.cancelled()
                    else None
                )
                state.in_flight.pop(attempt.attempt_id, None)
                if isinstance(outcome, BatchAttemptOutcome):
                    # A finished batch keeps the outcome it recorded.
                    self._apply_batch_outcome(attempt, outcome)
                    continue
                if isinstance(outcome, InternalError):
                    self._log_internal_error("processor call", outcome)
                    self._begin_stop(
                        RunStatus.FAILED, DistributedMapErrorType.INTERNAL_ERROR
                    )
                    continue
                for item in attempt.items:
                    self._fail_for_stop(item, ITEM_STOPPED_ERROR)
        if (
            state.preflight is PreflightState.OPEN
            and state.preflight_future is not None
            and state.preflight_future.cancel()
        ):
            state.preflight = PreflightState.DONE
            state.preflight_activity_id = None
            state.preflight_future = None
        if state.chunk is not None and state.chunk.future is not None:
            if state.chunk.future.cancel():
                state.chunk = None
            else:
                # A started chunk reads no further page.
                state.chunk.stop_flag.set()
        # A durable attempt whose child started is not touched.
        state.in_flight_work_stopped = True

    def _fail_waiting_durable_attempts(self) -> None:
        """Fail every durable attempt still in flight.

        It removes those attempts from the batches in flight and no link.
        """
        state = self.state
        for attempt in list(state.in_flight.values()):
            del state.in_flight[attempt.attempt_id]
            for item in attempt.items:
                self._fail_for_stop(item, ITEM_STOPPED_ERROR)

    def _request_size_target(self) -> int:
        # A durable child's input has the async invoke limit.
        if self.state.processor_preflight is FunctionPreflight.DURABLE:
            return MAX_ASYNC_INVOKE_INPUT_SIZE_BYTES
        return MAX_SYNC_INVOKE_INPUT_SIZE_BYTES

    def _start_group(self, attempts: list[BatchAttempt]) -> None:
        state = self.state
        for attempt in attempts:
            retry_index = next(
                (i for i, r in enumerate(state.retries) if r is attempt), None
            )
            if retry_index is not None:
                del state.retries[retry_index]
            elif state.prepared and state.prepared[0][1] is attempt.items:
                state.prepared.popleft()
            else:
                msg = "A started batch is neither a ready retry nor the next prepared batch"
                raise RuntimeError(msg)
            state.in_flight[attempt.attempt_id] = attempt
        activity_id = uuid.uuid4().hex
        functions = self._functions
        if functions is None:
            # Preflight fails a run without an adapter before any dispatch.
            msg = "A distributed map group started without a function adapter"
            raise RuntimeError(msg)
        durable: DurableGroupCall | None = None
        if state.processor_preflight is FunctionPreflight.DURABLE:
            recorded = state.resolved_processor
            if recorded is None or self._start_child is None:
                # Preflight records a durable processor's resolution, and the
                # executor always gives a starter. So this is a runner defect.
                msg = "A durable group started without a recorded processor or a child starter"
                raise RuntimeError(msg)
            durable = DurableGroupCall(
                recorded=recorded,
                run_id=state.run.run_id,
                name_prefix=state.options.processor.durable_execution_name_prefix,
                start_child=self._start_child,
            )
        call = GroupCall(
            functions=functions,
            processor_name=state.options.processor.function_name,
            run_arn=state.run.run_arn,
            account_id=state.run.account_id,
            region=_region(state.run),
            parent_execution_arn=state.run.execution_arn,
            response_types=state.options.processor.function_response_types,
            retain_output=state.limits.inline_results,
            durable=durable,
        )
        collector = call_group(
            call,
            attempts,
            self._processor_pool,
            lambda outcomes: self._post(GroupDone(activity_id, outcomes)),
        )
        state.groups[activity_id] = OpenGroup(activity_id, attempts, collector)

    def _close(self, status: OperationStatus) -> None:
        state = self.state
        # 1. Build the outcome from the state.
        error: ErrorObject | None = None
        if status is OperationStatus.FAILED:
            cause = state.cause
            error = (
                cause.to_error()
                if cause is not None and cause.error_type is not None
                else TerminalCause.failed(
                    DistributedMapErrorType.INTERNAL_ERROR
                ).to_error()
            )
        elif (
            status in (OperationStatus.STOPPED, OperationStatus.TIMED_OUT)
            and state.cause is not None
        ):
            error = state.cause.to_error()
        results: list[DistributedMapResultItem] | None = None
        # Results come on every close that retained an item outcome. A
        # SUCCEEDED close always has a list. A run past the limit
        # retains nothing and never closes SUCCEEDED, so it has none.
        if state.limits.inline_results and (
            status is OperationStatus.SUCCEEDED or state.results
        ):
            results = [entry for _, entry in sorted(state.results, key=lambda e: e[0])]
        # An INLINE run knows its total from the start, and counts it as read
        # once preflight passed.
        total = known_total(state)
        outcome = DistributedMapRunOutcome(
            status,
            DistributedMapDetails(
                distributed_map_run_arn=state.run.run_arn,
                source_exhausted=state.source_exhausted,
                error=error,
                total_count=total,
                success_count=state.succeeded,
                failure_count=state.failed,
                read_count=total
                if total is not None and state.preflight_passed
                else state.items_read,
                results=results,
            ),
        )
        for handle in state.timers.values():
            handle.cancel()
        state.timers.clear()
        state.closed = True
        try:
            # A closed parent cannot receive the outcome.
            if not state.parent_ended:
                self._finish(outcome)
        finally:
            self._remove()

    def _log_internal_error(self, what: str, error: InternalError) -> None:
        logger.error(
            "Distributed map run %s %s failed",
            self.state.run.run_arn,
            what,
            exc_info=error.exception,
        )

    # endregion Actions


def inline_result_size_bytes(entry: DistributedMapResultItem) -> int:
    """The bytes one retained item adds to the INLINE results.

    It is the UTF-8 length of the item's compact JSON plus one separator
    byte. An error with no member is left
    out.
    """
    record: dict[str, Any] = {"itemId": entry.item_id, "status": entry.status.value}
    if entry.output is not None:
        record["output"] = entry.output
    if entry.error is not None and (members := error_members(entry.error)):
        record["error"] = members
    return (
        payload_size_bytes(
            json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        )
        + 1
    )
