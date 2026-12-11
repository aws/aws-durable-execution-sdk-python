"""Interpretation of processor and reader function responses."""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapFunctionResponseType,
    ErrorObject,
)

from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallRejected,
    DistributedMapCallResult,
    DistributedMapCallServiceError,
    DistributedMapCallSucceeded,
    InvokeFailureCause,
    parse_function_json,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidProcessorResponseError,
    InvalidReaderResponseError,
)
from aws_durable_execution_sdk_python_testing.function_targets import (
    payload_size_bytes,
)

if TYPE_CHECKING:
    from collections.abc import Callable

INVALID_PROCESSOR_RESPONSE_ERROR = ErrorObject(
    message=(
        "The processor function returned invalid batchItemFailures or batchItemResults."
    ),
    type="ProcessorResponseInvalid",
    data=None,
    stack_trace=None,
)
# Each item's error for an infrastructure failure the service caused.
INTERNAL_ITEM_ERROR = ErrorObject(
    message="We encountered an internal error. Please try again.",
    type="InternalError",
    data=None,
    stack_trace=None,
)
MAX_READER_STATE_BYTES = 32_768
MAX_ITEMS_PER_PAGE = 10_000
# Lambda's synchronous response limit. An error copied to every item of a
# batch may take this many bytes divided by the item count.
MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES = 6_291_456
# A run's error is limited to this size.
MAX_RUN_ERROR_SIZE_BYTES = 1_048_576
PROCESSOR_INVOCATION_FAILED_PREFIX = (
    "The distributed map run could not invoke the processor function: "
)
READER_INVOCATION_FAILED_PREFIX = (
    "The distributed map run could not invoke the reader function: "
)
SOURCE_READ_FAILED_PREFIX = "The distributed map run could not read its source"
INVALID_READER_RESPONSE_MESSAGE = (
    f"{SOURCE_READ_FAILED_PREFIX}: the reader function's response is not a valid "
    "page of items."
)
READER_PAGE_ITEM_LIMIT_MESSAGE = (
    f"{SOURCE_READ_FAILED_PREFIX}: the reader function returned more items than "
    "the requested maxItemsPerPage."
)
READER_STATE_TOO_LARGE_MESSAGE = (
    f"{SOURCE_READ_FAILED_PREFIX}: the reader function returned a nextState larger "
    f"than {MAX_READER_STATE_BYTES} bytes."
)
READER_STATE_NOT_ADVANCED_MESSAGE = (
    f"{SOURCE_READ_FAILED_PREFIX}: the reader function returned a nextState equal "
    "to its input state."
)
READER_RESPONSE_TOO_LARGE_PREFIX = (
    f"{SOURCE_READ_FAILED_PREFIX}: the reader function's response is too large"
)
READER_FUNCTION_FAILED_PREFIX = (
    f"{SOURCE_READ_FAILED_PREFIX}: the reader function failed with "
)
# The run error when the failure that exhausted the reader's retries carries no error.
SOURCE_READ_FAILED_ERROR = ErrorObject(
    message=f"{SOURCE_READ_FAILED_PREFIX}.",
    type="SourceReadFailed",
    data=None,
    stack_trace=None,
)


def with_message_or_period(message: str | None) -> str:
    """``": "`` and ``message``, or a period when there is no message."""
    return "." if message is None else f": {message}"


def error_members(error: ErrorObject) -> dict[str, Any]:
    """The wire members of ``error``, without absent members."""
    return {
        key: value
        for key, value in (
            ("errorType", error.type),
            ("errorMessage", error.message),
            ("errorData", error.data),
            ("stackTrace", error.stack_trace),
        )
        if value is not None
    }


def error_size_bytes(error: ErrorObject) -> int:
    """The UTF-8 size of ``error`` as compact JSON, with member names and without absent members."""
    return payload_size_bytes(
        json.dumps(error_members(error), ensure_ascii=False, separators=(",", ":"))
    )


def limit_error(error: ErrorObject, max_bytes: int) -> ErrorObject:
    """Shorten ``error`` until it fits ``max_bytes``.

    It removes the stack trace first, then the error data, then cuts the
    message, and last the type. A cut keeps whole code points, and an
    empty prefix is no member.
    """
    if error_size_bytes(error) <= max_bytes:
        return error
    without_trace = ErrorObject(
        message=error.message, type=error.type, data=error.data, stack_trace=None
    )
    if error_size_bytes(without_trace) <= max_bytes:
        return without_trace
    kept = _longest_fitting_prefix(
        error.message,
        lambda m: ErrorObject(message=m, type=error.type, data=None, stack_trace=None),
        max_bytes,
    )
    if kept is not None:
        return ErrorObject(message=kept, type=error.type, data=None, stack_trace=None)
    kept_type = _longest_fitting_prefix(
        error.type,
        lambda t: ErrorObject(message=None, type=t, data=None, stack_trace=None),
        max_bytes,
    )
    return ErrorObject(message=None, type=kept_type, data=None, stack_trace=None)


def _longest_fitting_prefix(
    value: str | None,
    candidate: Callable[[str | None], ErrorObject],
    max_bytes: int,
) -> str | None:
    """The longest prefix of ``value`` whose candidate fits in ``max_bytes``.

    Returns ``None`` when ``value`` is ``None``, when the candidate without
    the member does not fit, or when only the empty prefix fits.
    """

    if value is None or error_size_bytes(candidate(None)) > max_bytes:
        return None
    text: str = value

    def prefix(count: int) -> str | None:
        return text[:count] if count else None

    low, high = 0, len(text)
    while low < high:
        mid = low + (high - low + 1) // 2
        if error_size_bytes(candidate(prefix(mid))) <= max_bytes:
            low = mid
        else:
            high = mid - 1
    return prefix(low)


@dataclass(frozen=True)
class ItemSucceeded:
    """The item succeeded, with the output the processor reported, if any."""

    output: str | None = None


@dataclass(frozen=True)
class ItemFailed:
    """The item failed this attempt, with the error details, if any."""

    error: ErrorObject | None = None

    @classmethod
    def from_report_error(cls, raw: Any) -> ItemFailed:
        """Parse the ``error`` of one reported item failure. Raise InvalidProcessorResponseError when malformed."""
        if raw is None:
            return cls()
        if not isinstance(raw, dict):
            raise InvalidProcessorResponseError
        error_type = raw.get("errorType")
        message = raw.get("errorMessage")
        data = raw.get("errorData")
        if not all(
            v is None or isinstance(v, str) for v in (error_type, message, data)
        ):
            raise InvalidProcessorResponseError
        stack_trace = raw.get("stackTrace")
        if stack_trace is not None and not (
            isinstance(stack_trace, list)
            and all(line is None or isinstance(line, str) for line in stack_trace)
        ):
            raise InvalidProcessorResponseError
        # Keep errorData and stackTrace of a reported item error.
        return cls(
            ErrorObject(
                message=message, type=error_type, data=data, stack_trace=stack_trace
            )
        )


ItemAttemptOutcome = ItemSucceeded | ItemFailed


class FailureKind(Enum):
    """How the failed items of one processor invocation may be retried."""

    FUNCTION = "FUNCTION"
    INFRASTRUCTURE = "INFRASTRUCTURE"
    CUSTOMER_TERMINAL = "CUSTOMER_TERMINAL"
    SERVICE_TERMINAL = "SERVICE_TERMINAL"


@dataclass(frozen=True)
class BatchAttemptOutcome:
    """Per-item outcomes of one processor invocation, in request order."""

    outcomes: list[ItemAttemptOutcome]
    failure_kind: FailureKind = FailureKind.FUNCTION

    @classmethod
    def from_invocation(
        cls,
        items: list[SourceItem],
        response_types: list[DistributedMapFunctionResponseType] | None,
        result: DistributedMapCallResult,
        *,
        retain_output: bool,
    ) -> BatchAttemptOutcome:
        """Resolve one processor invocation into per-item outcomes."""
        match result:
            case DistributedMapCallRejected(error=error):
                # A customer-terminal processor failure is not retried.
                return cls.all_failed(items, error, FailureKind.CUSTOMER_TERMINAL)
            case DistributedMapCallInfrastructureError(error=error, cause=cause):
                # An infrastructure retry does not count against the attempt limit.
                return cls.all_failed(
                    items,
                    INTERNAL_ITEM_ERROR
                    if cause is InvokeFailureCause.SERVICE
                    else error,
                    FailureKind.INFRASTRUCTURE,
                )
            case DistributedMapCallServiceError(error=error):
                return cls.all_failed(items, error, FailureKind.SERVICE_TERMINAL)
            case DistributedMapCallFunctionError(error=error):
                return cls.all_failed(items, error, FailureKind.FUNCTION)
            case DistributedMapCallSucceeded(payload=payload):
                reports_outcomes = (
                    DistributedMapFunctionResponseType.REPORT_BATCH_ITEM_OUTCOMES
                    in (response_types or [])
                )
                if not reports_outcomes:
                    return cls([ItemSucceeded() for _ in items])
                try:
                    return cls.from_item_report(items, payload, retain_output)
                except InvalidProcessorResponseError:
                    return cls.all_failed(
                        items, INVALID_PROCESSOR_RESPONSE_ERROR, FailureKind.FUNCTION
                    )

    @classmethod
    def all_failed(
        cls, items: list[SourceItem], error: ErrorObject | None, kind: FailureKind
    ) -> BatchAttemptOutcome:
        """Fail every item with ``error``, limited per item.

        A stopped durable child can report no error. Its items then carry none.
        """
        limited = (
            None
            if error is None
            else limit_error(
                error, MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES // max(1, len(items))
            )
        )
        return cls([ItemFailed(limited) for _ in items], kind)

    @classmethod
    def from_item_report(
        cls, items: list[SourceItem], payload: str | None, retain_output: bool
    ) -> BatchAttemptOutcome:
        """Parse a batch item report. Raise InvalidProcessorResponseError when malformed."""
        body: Any = {}
        if payload:
            try:
                body = parse_function_json(payload)
            except (ValueError, RecursionError) as e:
                raise InvalidProcessorResponseError from e
            if body is None:
                body = {}
            elif not isinstance(body, dict):
                raise InvalidProcessorResponseError
        known_ids = {item.item_id for item in items}
        outcomes: dict[str, ItemAttemptOutcome] = {}

        def reported_id(entry: dict[str, Any]) -> str:
            item_id = entry.get("itemIdentifier")
            if (
                not isinstance(item_id, str)
                or item_id not in known_ids
                or item_id in outcomes
            ):
                raise InvalidProcessorResponseError
            return item_id

        for entry in cls._entries(body, "batchItemResults"):
            item_id = reported_id(entry)
            output = entry.get("output")
            if output is not None and not isinstance(output, str):
                raise InvalidProcessorResponseError
            outcomes[item_id] = ItemSucceeded(output if retain_output else None)
        for entry in cls._entries(body, "batchItemFailures"):
            item_id = reported_id(entry)
            outcomes[item_id] = ItemFailed.from_report_error(entry.get("error"))
        return cls([outcomes.get(item.item_id, ItemSucceeded()) for item in items])

    @staticmethod
    def _entries(body: dict[str, Any], key: str) -> list[dict[str, Any]]:
        entries = body.get(key)
        if entries is None:
            return []
        if not isinstance(entries, list) or not all(
            isinstance(e, dict) for e in entries
        ):
            raise InvalidProcessorResponseError
        return entries


@dataclass(frozen=True)
class ReaderPage:
    """One validated reader page. ``next_state`` is None once the source ends."""

    items: list[str]
    next_state: str | None

    @classmethod
    def from_payload(
        cls, payload: str | None, max_items_per_page: int, state: str | None
    ) -> ReaderPage:
        """Validate one reader response, or raise InvalidReaderResponseError."""
        try:
            body = parse_function_json(payload) if payload else None
        except (ValueError, RecursionError) as e:
            raise InvalidReaderResponseError(INVALID_READER_RESPONSE_MESSAGE) from e
        if not isinstance(body, dict):
            raise InvalidReaderResponseError(INVALID_READER_RESPONSE_MESSAGE)
        raw_items = body.get("items")
        if not isinstance(raw_items, list):
            raise InvalidReaderResponseError(INVALID_READER_RESPONSE_MESSAGE)
        next_state = body.get("nextState")
        # Every type check comes before the item count, as the service reads
        # the whole page into its model first.
        if not all(isinstance(i, str) for i in raw_items) or (
            next_state is not None and not isinstance(next_state, str)
        ):
            raise InvalidReaderResponseError(INVALID_READER_RESPONSE_MESSAGE)
        if len(raw_items) > max_items_per_page:
            raise InvalidReaderResponseError(READER_PAGE_ITEM_LIMIT_MESSAGE)
        if (
            next_state is not None
            and payload_size_bytes(next_state) > MAX_READER_STATE_BYTES
        ):
            raise InvalidReaderResponseError(READER_STATE_TOO_LARGE_MESSAGE)
        if next_state is not None and next_state == state:
            raise InvalidReaderResponseError(READER_STATE_NOT_ADVANCED_MESSAGE)
        return cls(raw_items, next_state)
