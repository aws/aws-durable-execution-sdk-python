"""Tests for processor and reader response interpretation."""

from __future__ import annotations

import json

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapFunctionResponseType,
    ErrorObject,
)

from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallRejected,
    DistributedMapCallServiceError,
    DistributedMapCallSucceeded,
    InvokeFailureCause,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
from aws_durable_execution_sdk_python_testing.dmap.responses import (
    MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES,
    error_size_bytes,
    limit_error,
    BatchAttemptOutcome,
    FailureKind,
    ItemFailed,
    ItemSucceeded,
    ReaderPage,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidReaderResponseError,
)


ITEMS = [SourceItem(0, "a"), SourceItem(1, "b"), SourceItem(2, "c")]
OUTCOMES = [DistributedMapFunctionResponseType.REPORT_BATCH_ITEM_OUTCOMES]
ERROR = ErrorObject(message="boom", type="ValueError", data=None, stack_trace=None)


def _resolve_outcomes(
    payload: str | None, *, retain_output: bool = True
) -> BatchAttemptOutcome:
    return BatchAttemptOutcome.from_invocation(
        ITEMS,
        OUTCOMES,
        DistributedMapCallSucceeded(payload),
        retain_output=retain_output,
    )


def test_batch_mode_success_ignores_the_response() -> None:
    body = json.dumps({"batchItemFailures": [{"itemIdentifier": "item-0"}]})

    outcome = BatchAttemptOutcome.from_invocation(
        ITEMS, None, DistributedMapCallSucceeded(body), retain_output=True
    )

    assert outcome.outcomes == [ItemSucceeded(), ItemSucceeded(), ItemSucceeded()]


@pytest.mark.parametrize(
    ("result", "kind"),
    [
        (DistributedMapCallFunctionError(ERROR), FailureKind.FUNCTION),
        (DistributedMapCallRejected(ERROR), FailureKind.CUSTOMER_TERMINAL),
        (
            DistributedMapCallInfrastructureError(ERROR, InvokeFailureCause.CUSTOMER),
            FailureKind.INFRASTRUCTURE,
        ),
        (DistributedMapCallServiceError(ERROR), FailureKind.SERVICE_TERMINAL),
    ],
)
def test_invocation_failure_fails_every_item_with_its_kind(
    result: DistributedMapCallFunctionError
    | DistributedMapCallRejected
    | DistributedMapCallInfrastructureError
    | DistributedMapCallServiceError,
    kind: FailureKind,
) -> None:
    outcome = BatchAttemptOutcome.from_invocation(
        ITEMS, OUTCOMES, result, retain_output=True
    )

    assert outcome.outcomes == [ItemFailed(ERROR)] * 3
    assert outcome.failure_kind is kind


def test_a_service_caused_infrastructure_error_fails_every_item_internal() -> None:
    outcome = BatchAttemptOutcome.from_invocation(
        ITEMS,
        OUTCOMES,
        DistributedMapCallInfrastructureError(ERROR, InvokeFailureCause.SERVICE),
        retain_output=True,
    )

    internal = ErrorObject(
        message="We encountered an internal error. Please try again.",
        type="InternalError",
        data=None,
        stack_trace=None,
    )
    assert outcome.outcomes == [ItemFailed(internal)] * 3
    assert outcome.failure_kind is FailureKind.INFRASTRUCTURE


@pytest.mark.parametrize(
    "payload",
    [None, "", "null", "{}", '{"batchItemFailures":null,"batchItemResults":[]}'],
)
def test_empty_outcome_reports_succeed_every_item(payload: str | None) -> None:
    outcome = _resolve_outcomes(payload)

    assert outcome.outcomes == [ItemSucceeded()] * 3


def test_item_outcomes_split_results_failures_and_unlisted_items() -> None:
    body = json.dumps(
        {
            "batchItemResults": [{"itemIdentifier": "item-0", "output": '"ok"'}],
            "batchItemFailures": [
                {
                    "itemIdentifier": "item-1",
                    "error": {
                        "errorType": "ValueError",
                        "errorMessage": "boom",
                        "errorData": "d",
                        "stackTrace": ["l1"],
                    },
                }
            ],
        }
    )

    outcome = _resolve_outcomes(body)

    assert outcome.outcomes == [
        ItemSucceeded('"ok"'),
        ItemFailed(
            ErrorObject(message="boom", type="ValueError", data="d", stack_trace=["l1"])
        ),
        ItemSucceeded(),
    ]


def test_failure_without_error_has_no_details() -> None:
    body = json.dumps({"batchItemFailures": [{"itemIdentifier": "item-2"}]})

    assert _resolve_outcomes(body).outcomes[2] == ItemFailed(None)


def test_output_is_dropped_when_not_retained() -> None:
    body = json.dumps(
        {"batchItemResults": [{"itemIdentifier": "item-0", "output": "1"}]}
    )

    assert _resolve_outcomes(body, retain_output=False).outcomes[0] == ItemSucceeded()


def test_null_output_succeeds_without_output() -> None:
    body = json.dumps(
        {"batchItemResults": [{"itemIdentifier": "item-0", "output": None}]}
    )

    outcome = _resolve_outcomes(body)

    assert outcome.outcomes[0] == ItemSucceeded()
    assert outcome.failure_kind is FailureKind.FUNCTION


def test_a_null_stack_trace_element_is_kept() -> None:
    body = (
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": '
        '{"errorType": "T", "stackTrace": ["a", null]}}]}'
    )

    assert _resolve_outcomes(body).outcomes[0] == ItemFailed(
        # ErrorObject types stack_trace as list[str], but the item report keeps a null.
        ErrorObject(message=None, type="T", data=None, stack_trace=["a", None])  # type: ignore[list-item]
    )


@pytest.mark.parametrize(
    "body",
    [
        "not json",
        "[]",
        '"text"',
        '{"batchItemFailures": {}}',
        '{"batchItemFailures": [null]}',
        '{"batchItemFailures": [{}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-9"}]}',
        '{"batchItemFailures": [{"itemIdentifier": 0}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0"}, {"itemIdentifier": "item-0"}]}',
        '{"batchItemResults": [{"itemIdentifier": "item-0"}], "batchItemFailures": [{"itemIdentifier": "item-0"}]}',
        '{"batchItemResults": [{"itemIdentifier": "item-0", "output": {"a": 1}}]}',
        '{"batchItemResults": [{"itemIdentifier": "item-0", "output": [1]}]}',
        '{"batchItemResults": [{"itemIdentifier": "item-0", "output": 1.50}]}',
        '{"batchItemResults": [{"itemIdentifier": "item-0", "output": true}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"errorType": 1}}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"errorMessage": true}}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"errorData": 2}}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"stackTrace": ["a", 3]}}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": "x"}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"errorType": {}}}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"stackTrace": "x"}}]}',
        '{"batchItemFailures": [{"itemIdentifier": "item-0", "error": {"stackTrace": [[1]]}}]}',
        "[" * 100_000,
    ],
)
def test_invalid_outcome_reports_fail_every_item(body: str) -> None:
    outcome = _resolve_outcomes(body)

    expected = ErrorObject(
        message="The processor function returned invalid batchItemFailures or batchItemResults.",
        type="ProcessorResponseInvalid",
        data=None,
        stack_trace=None,
    )
    assert outcome.outcomes == [ItemFailed(expected)] * 3
    assert outcome.failure_kind is FailureKind.FUNCTION


def test_reader_page_parses_items_and_next_state() -> None:
    page = ReaderPage.from_payload('{"items":["1","2"],"nextState":"n"}', 2, "s")

    assert page == ReaderPage(["1", "2"], "n")


def test_reader_page_ignores_text_after_the_first_json_value() -> None:
    assert ReaderPage.from_payload(' {"items":["1"]} {"x":1}', 2, None) == (
        ReaderPage(["1"], None)
    )


def test_reader_page_without_next_state_ends_the_source() -> None:
    assert ReaderPage.from_payload('{"items":[]}', 2, None) == ReaderPage([], None)
    assert (
        ReaderPage.from_payload('{"items":[],"nextState":null}', 2, "s").next_state
        is None
    )


PREFIX = "The distributed map run could not read its source: "
INVALID = PREFIX + "the reader function's response is not a valid page of items."
TOO_MANY = (
    PREFIX
    + "the reader function returned more items than the requested maxItemsPerPage."
)
STATE_TOO_LARGE = (
    PREFIX + "the reader function returned a nextState larger than 32768 bytes."
)
NOT_ADVANCED = (
    PREFIX + "the reader function returned a nextState equal to its input state."
)


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (None, INVALID),
        ("", INVALID),
        ("null", INVALID),
        ("bad", INVALID),
        ("[]", INVALID),
        ("{}", INVALID),
        ('{"items": null}', INVALID),
        ('{"items": "a"}', INVALID),
        ('{"items": [null]}', INVALID),
        ('{"items": [{"a": 1}]}', INVALID),
        ('{"items": [[1]]}', INVALID),
        ('{"items": [], "nextState": {"a": 1}}', INVALID),
        ('{"items": [], "nextState": [1]}', INVALID),
        ('{"items": [NaN]}', INVALID),
        ('{"items": [1.50]}', INVALID),
        ('{"items": [true]}', INVALID),
        ('{"items": [], "nextState": 1.50}', INVALID),
        ('{"items": [], "nextState": false}', INVALID),
        ('{"items": ["1","2","3"], "nextState": 5}', INVALID),
        ('{"items": [], "x": Infinity}', INVALID),
        ("[" * 100_000, INVALID),
        ('{"items": ["1","2","3"]}', TOO_MANY),
        ('{"items": [], "nextState": "s"}', NOT_ADVANCED),
        (json.dumps({"items": [], "nextState": "x" * 32_769}), STATE_TOO_LARGE),
    ],
)
def test_invalid_reader_pages_raise_invalid_reader_response(
    body: str | None, message: str
) -> None:
    with pytest.raises(InvalidReaderResponseError) as raised:
        ReaderPage.from_payload(body, 2, "s")

    assert raised.value.message == message


def test_reader_state_at_the_size_limit_is_accepted() -> None:
    state = "x" * 32_768

    assert ReaderPage.from_payload(
        json.dumps({"items": [], "nextState": state}), 2, None
    ) == (ReaderPage([], state))


def test_report_error_without_details_is_a_failure_without_error() -> None:
    assert ItemFailed.from_report_error(None) == ItemFailed()


def test_all_failed_fails_every_item_with_the_kind() -> None:
    outcome = BatchAttemptOutcome.all_failed(ITEMS, ERROR, FailureKind.INFRASTRUCTURE)

    assert outcome == BatchAttemptOutcome(
        [ItemFailed(ERROR)] * 3, FailureKind.INFRASTRUCTURE
    )


# region per-item error limit


def test_error_size_counts_compact_json_with_member_names() -> None:
    error = ErrorObject(message="é", type="T", data=None, stack_trace=["s"])

    # {"errorType":"T","errorMessage":"é","stackTrace":["s"]}, é is 2 bytes.
    assert error_size_bytes(error) == len(
        '{"errorType":"T","errorMessage":"é","stackTrace":["s"]}'.encode()
    )


def test_limit_removes_the_stack_trace_first() -> None:
    error = ErrorObject(message="m", type="T", data="d", stack_trace=["x" * 100])
    limited = limit_error(error, error_size_bytes(error) - 1)

    assert limited == ErrorObject(message="m", type="T", data="d", stack_trace=None)


def test_limit_removes_the_data_second() -> None:
    error = ErrorObject(message="m", type="T", data="d" * 100, stack_trace=["s"])
    limited = limit_error(
        error,
        error_size_bytes(
            ErrorObject(message="m", type="T", data=None, stack_trace=None)
        ),
    )

    assert limited == ErrorObject(message="m", type="T", data=None, stack_trace=None)


def test_limit_cuts_the_message_to_whole_code_points() -> None:
    error = ErrorObject(message="ab😀cd", type="T", data=None, stack_trace=None)
    # Three bytes more than "ab" fits no part of the 4-byte emoji.
    target = ErrorObject(message="ab", type="T", data=None, stack_trace=None)
    limited = limit_error(error, error_size_bytes(target) + 3)

    assert limited == target


def test_limit_cuts_the_type_last() -> None:
    error = ErrorObject(message="m" * 50, type="LongType", data=None, stack_trace=None)
    target = ErrorObject(message=None, type="Long", data=None, stack_trace=None)
    limited = limit_error(error, error_size_bytes(target))

    assert limited == target


def test_whole_batch_error_is_limited_per_item_in_order() -> None:
    # Two items, so each copy may hold half the sync response limit.
    items = ITEMS[:2]
    per_item = MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES // 2
    big = ErrorObject(
        message="m" * per_item, type="T", data="d" * 10, stack_trace=["s"] * 10
    )
    outcome = BatchAttemptOutcome.from_invocation(
        items, None, DistributedMapCallFunctionError(big), retain_output=True
    )

    for item in outcome.outcomes:
        assert isinstance(item, ItemFailed)
        assert item.error is not None
        assert item.error.stack_trace is None
        assert item.error.data is None
        assert item.error.type == "T"
        assert item.error.message is not None
        assert 0 < len(item.error.message) < per_item
        assert error_size_bytes(item.error) <= per_item


def test_a_reported_item_failure_is_not_limited() -> None:
    items = ITEMS[:2]
    message = "m" * (MAX_SYNC_INVOKE_OUTPUT_SIZE_BYTES // 2)
    payload = json.dumps(
        {
            "batchItemFailures": [
                {
                    "itemIdentifier": "item-0",
                    "error": {
                        "errorType": "T",
                        "errorMessage": message,
                        "stackTrace": ["s"],
                    },
                }
            ]
        }
    )
    outcome = BatchAttemptOutcome.from_invocation(
        items, OUTCOMES, DistributedMapCallSucceeded(payload), retain_output=True
    )

    failed = outcome.outcomes[0]
    assert isinstance(failed, ItemFailed)
    assert failed.error is not None
    assert failed.error.message == message
    assert failed.error.stack_trace == ["s"]


# endregion
