"""An event driver for the distributed map engine.

It plays the run lane. Events posted by the engine, by activities and by
timers are run one at a time, in the order of their (simulated) time.
Real timers fire at their due time on the driver's monotonic clock. The
driver's clock follows the skip rule. In skip mode ``arm`` jumps the
virtual clock and returns 0, otherwise it returns the remaining delay.
"""

from __future__ import annotations

import contextlib
import datetime
import json
import queue
import threading
from concurrent.futures import Executor, Future
from dataclasses import dataclass, field
from collections.abc import Iterator
from typing import Any

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    DistributedMapFunctionResponseType,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapResultCollectionConfig,
    DistributedMapResultCollectionMode,
    DistributedMapSourceConfig,
    ErrorObject,
)

from aws_durable_execution_sdk_python_testing.dmap.activities import (
    ChildNameHeld,
    ChildStarted,
    ChildStartResult,
    ReaderExecutionEnd,
    ReaderStart,
)
from aws_durable_execution_sdk_python_testing.dmap import engine as engine_module
from aws_durable_execution_sdk_python_testing.dmap.engine import (
    DistributedMapEngine,
    DistributedMapRun,
)
from aws_durable_execution_sdk_python_testing.dmap.events import DurableBatchDone, Start
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallRejected,
    DistributedMapCallResult,
    DistributedMapCallServiceError,
    DistributedMapCallSucceeded,
    FunctionCall,
    InvokeFailureCause,
    ResolvedFunction,
)
from aws_durable_execution_sdk_python_testing.dmap.registry import InboxEntry
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    CompletionTolerance,
    RetryPolicy,
    RunLimits,
)
from aws_durable_execution_sdk_python_testing.dmap.state import (
    DistributedMapRunOutcome,
    DistributedMapState,
    FunctionPreflight,
)
from aws_durable_execution_sdk_python_testing.function_targets import (
    FunctionConfig,
    FunctionTarget,
    RawApiError,
    RawCallResult,
    RawFunctionError,
    RawSucceeded,
)


@contextlib.contextmanager
def record_outcomes() -> Iterator[list[DistributedMapRunOutcome]]:
    """Record every outcome ``_close`` builds while the block runs, delivered or dropped."""
    built: list[DistributedMapRunOutcome] = []
    real = engine_module.DistributedMapRunOutcome

    def build(*args: Any, **kwargs: Any) -> DistributedMapRunOutcome:
        outcome = real(*args, **kwargs)
        built.append(outcome)
        return outcome

    engine_module.DistributedMapRunOutcome = build  # type: ignore[assignment,misc]
    try:
        yield built
    finally:
        engine_module.DistributedMapRunOutcome = real  # type: ignore[misc]


RUN_ARN = "arn:aws:lambda:us-east-1:123456789012:function:parent:$LATEST/durable-execution/e/i/distributed-map-run/abc"
PARENT = "parent-execution"
START = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
OUTCOMES = [DistributedMapFunctionResponseType.REPORT_BATCH_ITEM_OUTCOMES]
BOOM = ErrorObject(message="boom", type="ValueError", data=None, stack_trace=None)
NO_FAILURE_LIMIT = DistributedMapCompletionConfig(tolerated_failure_percentage=100)
# The step bound of a test loop that waits for one event.
MAX_STEPS = 1_000


def options(
    items: list[str] | None = None,
    *,
    source: DistributedMapSourceConfig | None = None,
    max_items: int | None = None,
    max_concurrency: int = 1,
    # One item per batch unless a test sets another size.
    batch_size: int | None = 1,
    response_types: list[DistributedMapFunctionResponseType] | None = None,
    max_retry_attempts: int | None = None,
    max_retry_duration: int | None = None,
    completion: DistributedMapCompletionConfig | None = None,
    inline_results: bool = False,
    timeout: int | None = None,
    name_prefix: str | None = None,
) -> DistributedMapOptions:
    return DistributedMapOptions(
        max_concurrency=max_concurrency,
        source=source
        or DistributedMapSourceConfig.create_inline(items or [], max_items=max_items),
        processor=DistributedMapProcessorConfig(
            function_name="processor",
            function_response_types=response_types,
            batch_size=batch_size,
            max_retry_attempts=max_retry_attempts,
            max_retry_duration_seconds=max_retry_duration,
            durable_execution_name_prefix=name_prefix,
        ),
        completion_config=completion,
        result_collection=DistributedMapResultCollectionConfig(
            DistributedMapResultCollectionMode.INLINE
        )
        if inline_results
        else None,
        timeout_seconds=timeout,
    )


def to_raw(result: DistributedMapCallResult) -> RawCallResult:
    """A raw result that ``to_call_result`` converts back to ``result``."""
    match result:
        case DistributedMapCallSucceeded(payload=payload):
            return RawSucceeded((payload or "").encode())
        case DistributedMapCallFunctionError(error=error):
            body = {
                "errorType": error.type,
                "errorMessage": error.message,
                "errorData": error.data,
                "stackTrace": error.stack_trace,
            }
            return RawFunctionError(json.dumps(body).encode(), "Unhandled")
        case DistributedMapCallRejected(error=error):
            return RawApiError(400, error.type, error.message, "ClientError", "")
        case DistributedMapCallInfrastructureError(error=error, cause=cause):
            status = 503 if cause is InvokeFailureCause.SERVICE else 429
            return RawApiError(status, error.type, error.message, "ClientError", "")
        case DistributedMapCallServiceError(error=error):
            return RawApiError(
                400, "InvalidRequestContentException", error.message, "ClientError", ""
            )
    msg = f"unknown result {result!r}"
    raise TypeError(msg)


@dataclass
class FakeFunction:
    """Record each request and answer through ``respond``."""

    respond: Any = None
    requests: list[dict[str, Any]] = field(default_factory=list)
    names: list[str] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def __call__(self, name: str, request: dict[str, Any]) -> DistributedMapCallResult:
        with self.lock:
            self.names.append(name)
            self.requests.append(request)
        if self.respond is None:
            return DistributedMapCallSucceeded(None)
        return self.respond(request)

    @property
    def item_ids(self) -> list[list[str]]:
        return [[r["itemId"] for r in req["records"]] for req in self.requests]


READER = "reader"


class FakeFunctions:
    """A ``DistributedMapFunctions`` with one processor and the reader ``"reader"``."""

    def __init__(
        self,
        processor: FakeFunction,
        preflight: FunctionPreflight,
        reader: FakeFunction | None = None,
        reader_preflight: FunctionPreflight = FunctionPreflight.READY,
    ) -> None:
        self.processor = processor
        self.preflight = preflight
        self.reader = reader or FakeFunction()
        self.reader_preflight = reader_preflight
        self.resolved = ResolvedFunction(
            FunctionConfig(is_durable=preflight is FunctionPreflight.DURABLE), object()
        )
        self.resolved_reader = ResolvedFunction(
            FunctionConfig(is_durable=reader_preflight is FunctionPreflight.DURABLE),
            object(),
        )
        self.resolve_calls = 0

    def resolve(self, target: FunctionTarget) -> ResolvedFunction | None:
        self.resolve_calls += 1
        if target.name == READER:
            if self.reader_preflight is FunctionPreflight.NOT_INVOCABLE:
                return None
            return self.resolved_reader
        if self.preflight is FunctionPreflight.NOT_INVOCABLE:
            return None
        return self.resolved

    def call(self, call: FunctionCall) -> RawCallResult:
        function = self.reader if call.target.name == READER else self.processor
        return to_raw(function(call.target.name, json.loads(call.payload)))


class InlineExecutor(Executor):
    """Run each submitted call on the submitting thread."""

    def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Future[Any]:
        future: Future[Any] = Future()
        future.set_running_or_notify_cancel()
        try:
            future.set_result(fn(*args, **kwargs))
        except BaseException as e:  # noqa: BLE001
            future.set_exception(e)
        return future


class HeldExecutor(Executor):
    """Keep each submitted call pending until the test starts or runs it."""

    def __init__(self) -> None:
        self.held: list[tuple[Future[Any], Any, tuple[Any, ...]]] = []

    def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Future[Any]:
        future: Future[Any] = Future()
        self.held.append((future, fn, args))
        return future

    def run(self, index: int) -> None:
        future, fn, args = self.held[index]
        if future.set_running_or_notify_cancel():
            future.set_result(fn(*args))

    def mark_running(self, index: int) -> None:
        """Make the call started, so cancel no longer stops it."""
        self.held[index][0].set_running_or_notify_cancel()

    def finish(self, index: int) -> None:
        """Run a call that ``mark_running`` started."""
        future, fn, args = self.held[index]
        future.set_result(fn(*args))


class FakeChildren:
    """The engine's durable child ports, with links kept as DistributedMapRuns keeps them."""

    def __init__(self, driver: EngineDriver) -> None:
        self._driver = driver
        self._lock = threading.Lock()
        self.starts: list[Any] = []
        self.stops: list[tuple[str, ErrorObject]] = []
        self.links: dict[str, tuple[int, int]] = {}
        self.launch = True
        # When set, every start reports this execution as the name holder.
        self.holder: str | None = None

    def start(self, start: Any) -> ChildStartResult:
        with self._lock:
            arn = f"child-{len(self.starts)}"
            self.starts.append(start)
            if self.holder is not None:
                return ChildNameHeld(self.holder)
            if not self.launch:
                return None
            self.links[arn] = (start.batch, start.attempt)
            return ChildStarted()

    def stop(self, arn: str, error: ErrorObject) -> None:
        self.stops.append((arn, error))

    def run(self) -> list[str]:
        """Return the linked ARNs and keep the links, as ``run_children`` does."""
        with self._lock:
            return list(self.links)

    def remove(self) -> list[str]:
        with self._lock:
            arns = list(self.links)
            self.links.clear()
        return arns

    def complete(
        self,
        arn: str,
        status: str,
        output: str | None = None,
        error: ErrorObject | None = None,
    ) -> None:
        """Remove the link and post ``DurableBatchDone``, as ``complete_child`` does."""
        with self._lock:
            link = self.links.pop(arn, None)
        if link is not None:
            self._driver.post(DurableBatchDone(*link, status, output, error))


class DriverClock:
    """The runner clock as seen by one run, driven by the driver's time."""

    def __init__(self, driver: EngineDriver, *, skip: bool) -> None:
        self._driver = driver
        self._skip = skip
        self.virtual_offset = 0.0

    def now(self) -> datetime.datetime:
        return START + datetime.timedelta(
            seconds=self._driver.now_seconds + self.virtual_offset
        )

    def arm(self, wake: datetime.datetime) -> float:
        delay = (wake - self.now()).total_seconds()
        if self._skip:
            self.virtual_offset += max(0.0, delay)
            return 0.0
        return max(0.0, delay)

    def advance(self, seconds: float) -> None:
        """Real time passes, for example inside a processor call."""
        self._driver.now_seconds += seconds

    @property
    def elapsed(self) -> float:
        return (self.now() - START).total_seconds()


class _Timer:
    def __init__(self, due: float, callback: Any) -> None:
        self.due = due
        self.callback = callback
        self.cancelled = False

    def cancel(self) -> bool:
        self.cancelled = True
        return True


class FakeReaders:
    """The engine's ``run_reader`` port. It records each start and returns scripted ends."""

    def __init__(self) -> None:
        self.starts: list[ReaderStart] = []
        self.ends: list[ReaderExecutionEnd | None] = []
        # Whether each call found the stop flag set.
        self.stop_flags_seen: list[bool] = []
        # Runs at the start of each call, before the scripted end is returned.
        self.on_run: Any = None

    def run(
        self, start: ReaderStart, stop_flag: threading.Event
    ) -> ReaderExecutionEnd | None:
        self.starts.append(start)
        if self.on_run is not None:
            self.on_run(stop_flag)
        self.stop_flags_seen.append(stop_flag.is_set())
        return self.ends.pop(0) if self.ends else None


class EngineDriver:
    """Runs one engine's lane tasks in time order."""

    def __init__(
        self,
        opts: DistributedMapOptions,
        *,
        processor: FakeFunction | None = None,
        preflight: FunctionPreflight = FunctionPreflight.READY,
        reader: FakeFunction | None = None,
        reader_preflight: FunctionPreflight = FunctionPreflight.READY,
        skip: bool = True,
        processor_pool: Executor | None = None,
        reader_pool: Executor | None = None,
        functions: Any = None,
        wait_for_threads: bool = False,
        no_functions: bool = False,
    ) -> None:
        """A test that passes a real pool shuts it down itself."""
        self.now_seconds = 0.0
        self.clock = DriverClock(self, skip=skip)
        self.processor = processor or FakeFunction()
        self.reader = reader or FakeFunction()
        self.functions = (
            None
            if no_functions
            else functions
            or FakeFunctions(self.processor, preflight, self.reader, reader_preflight)
        )
        self.outcomes: list[DistributedMapRunOutcome] = []
        self.removed = False
        self.handled: list[Any] = []
        self.timers: list[_Timer] = []
        self.closing = False
        self.started = False
        self._queue: queue.Queue[tuple[float, int, InboxEntry]] = queue.Queue()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._pending: list[tuple[float, int, InboxEntry]] = []
        self._wait_for_threads = wait_for_threads
        # A timer posts at its due time, even when the driver's time is later.
        self._stamp: float | None = None
        effective = opts
        run = DistributedMapRun(
            execution_arn=PARENT,
            run_arn=RUN_ARN,
            account_id="123456789012",
            started_at=START,
        )
        reader_config = effective.source.reader_config
        self.state = DistributedMapState(
            run=run,
            operation_id="op-1",
            options=effective,
            skip_backoffs=skip,
            limits=RunLimits.from_options(effective),
            retry_policy=RetryPolicy.from_processor_config(effective.processor),
            tolerance=CompletionTolerance.create(effective.completion_config),
            reader_state=reader_config.initial_state
            if reader_config is not None
            else None,
        )
        self.children = FakeChildren(self)
        self.readers = FakeReaders()
        self.engine = DistributedMapEngine(
            self.state,
            functions=self.functions,
            reader_pool=reader_pool or InlineExecutor(),
            processor_pool=processor_pool or InlineExecutor(),
            post=self.post,
            call_later=self.call_later,
            clock=self.clock,
            finish=self.outcomes.append,
            remove=self._remove,
            is_closing=lambda: self.closing,
            monotonic=lambda: self.now_seconds,
            start_child=self.children.start,
            run_reader=self.readers.run,
            stop_child=self.children.stop,
            run_children=self.children.run,
            remove_children=lambda: self.children.remove(),
        )
        # Every outcome Close builds, including one dropped after a parent end.
        self.built: list[DistributedMapRunOutcome] = []
        close = self.engine._close  # noqa: SLF001

        def record(status: Any) -> None:
            with record_outcomes() as built:
                close(status)
            self.built.extend(built)

        self.engine._close = record  # type: ignore[method-assign]  # noqa: SLF001

    def _remove(self) -> None:
        # As the executor's remove port does, remove the run's links and stop
        # each linked child once.
        from aws_durable_execution_sdk_python_testing.dmap.state import (
            ITEM_STOPPED_ERROR,
        )

        self.removed = True
        for arn in self.children.remove():
            self.children.stop(arn, ITEM_STOPPED_ERROR)

    def post(self, event: Any) -> None:
        with self._seq_lock:
            self._seq += 1
            seq = self._seq
        stamp = self.now_seconds if self._stamp is None else self._stamp
        # As DistributedMapRuns.post, the entry records the run-timeline point.
        self._queue.put((stamp, seq, InboxEntry(event, self.engine.run_point())))

    def handle(self, event: Any) -> None:
        """Apply ``event`` now, alone in one decision pass."""
        self.engine.handle([InboxEntry(event, self.engine.run_point())])

    def call_later(self, delay: float, callback: Any) -> _Timer:
        timer = _Timer(self.now_seconds + delay, callback)
        self.timers.append(timer)
        return timer

    def _drain_queue(self) -> None:
        while True:
            try:
                self._pending.append(self._queue.get_nowait())
            except queue.Empty:
                return

    def _handle_next_event(self) -> None:
        _, _, entry = self._pending.pop(0)
        self.handled.append(entry.event)
        # One entry per pass, as a lane that runs each pass before the next
        # post.
        self.engine.handle([entry])

    def step_event(self) -> bool:
        """Run the next posted event, but fire no timer. False when none is posted."""
        self._drain_queue()
        if not self._pending:
            return False
        self._pending.sort(key=lambda p: (p[0], p[1]))
        self._handle_next_event()
        return True

    def step(self) -> bool:
        """Run the next event or timer. False when nothing is left."""
        self._drain_queue()
        live = [t for t in self.timers if not t.cancelled]
        earliest = min(live, key=lambda t: t.due) if live else None
        if self._pending:
            self._pending.sort(key=lambda p: (p[0], p[1]))
            posted_at, _, _ = self._pending[0]
            if earliest is None or posted_at <= earliest.due:
                self._handle_next_event()
                return True
        if (
            not self._pending
            and self._wait_for_threads
            and self.state.work_in_flight
            and not self.state.closed
        ):
            self._pending.append(self._queue.get(timeout=10))
            return True
        if earliest is None:
            return False
        self.timers.remove(earliest)
        self.now_seconds = max(self.now_seconds, earliest.due)
        self._stamp = earliest.due
        try:
            earliest.callback()
        finally:
            self._stamp = None
        return True

    def start(self) -> None:
        self.started = True
        self.post(Start())

    def run_until_closed(self, max_steps: int = 100_000) -> DistributedMapRunOutcome:
        if not self.started:
            self.start()
        for _ in range(max_steps):
            if self.state.closed:
                break
            if not self.step():
                break
        assert self.state.closed, "the run did not close"
        assert self.removed
        assert len(self.built) == 1
        # A closed parent cannot receive the outcome, so it is dropped.
        assert self.outcomes == ([] if self.state.parent_ended else self.built)
        return self.built[0]

    def run_until_idle(self, max_steps: int = 100_000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return


def reader_source(
    initial_state: str | None = None,
    max_items: int | None = None,
    name: str = READER,
) -> DistributedMapSourceConfig:
    return DistributedMapSourceConfig.create_reader(
        name, initial_state, max_items=max_items
    )


def pages(*bodies: dict[str, Any]) -> Any:
    """A reader that returns each body in turn."""
    remaining = list(bodies)

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        return DistributedMapCallSucceeded(json.dumps(remaining.pop(0)))

    return respond


def error_type(outcome: DistributedMapRunOutcome) -> str | None:
    error = outcome.details.error
    return None if error is None else error.type
