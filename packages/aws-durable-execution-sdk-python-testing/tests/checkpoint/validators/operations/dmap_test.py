"""Unit tests for the distributed map operation validator."""

from dataclasses import replace

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    DistributedMapDestinationConfig,
    DistributedMapDestinationInclude,
    DistributedMapDestinationType,
    DistributedMapInlineSourceConfig,
    DistributedMapOnFailureConfig,
    DistributedMapOnSuccessConfig,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapReaderFunctionSourceConfig,
    DistributedMapS3DestinationConfig,
    DistributedMapS3ObjectConfig,
    DistributedMapS3SourceConfig,
    DistributedMapS3SourceType,
    DistributedMapSourceConfig,
    DistributedMapSourceFormat,
    DistributedMapSourceType,
    Operation,
    OperationAction,
    OperationStatus,
    OperationType,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.validators.checkpoint import (
    CheckpointValidator,
)
from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.dmap import (
    DistributedMapOperationValidator,
)
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    S3_DESTINATION_UNSUPPORTED_MESSAGE,
    S3_SOURCE_UNSUPPORTED_MESSAGE,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)
from aws_durable_execution_sdk_python_testing.execution import Execution
from aws_durable_execution_sdk_python_testing.model import StartDurableExecutionInput


ACCOUNT = "123456789012"
COMPLETION_MESSAGE = (
    "CompletionConfig must set exactly one of ToleratedFailureCount (0 or more) "
    "and ToleratedFailurePercentage (0 to 100), and may set MinimumSampleSize "
    "(1 or more) only with ToleratedFailurePercentage."
)


def _execution(region: str | None = "us-west-2") -> Execution:
    execution = Execution.new(
        StartDurableExecutionInput(
            account_id=ACCOUNT,
            function_name="parent",
            function_qualifier="$LATEST",
            execution_name="run",
            execution_timeout_seconds=60,
            execution_retention_period_days=1,
        )
    )
    execution.region = region
    return execution


def _options(**changes) -> DistributedMapOptions:
    options = DistributedMapOptions(
        max_concurrency=2,
        source=DistributedMapSourceConfig.create_inline(['"a"', '"b"']),
        processor=DistributedMapProcessorConfig(function_name="proc"),
    )
    return replace(options, **changes)


def _processor(**changes) -> DistributedMapProcessorConfig:
    return replace(DistributedMapProcessorConfig(function_name="proc"), **changes)


def _reader(function_name: str = "reader", initial_state: str | None = None):
    return DistributedMapSourceConfig.create_reader(function_name, initial_state)


def _on_success(
    include: list[DistributedMapDestinationInclude] | None = None,
    key_prefix: str = "out/",
) -> DistributedMapOnSuccessConfig:
    return DistributedMapOnSuccessConfig(
        type=DistributedMapDestinationType.S3,
        include=include
        if include is not None
        else [DistributedMapDestinationInclude.OUTPUT],
        s3_destination_config=DistributedMapS3DestinationConfig(
            bucket="bucket", key_prefix=key_prefix
        ),
    )


def _on_failure(
    include: list[DistributedMapDestinationInclude] | None = None,
    key_prefix: str = "err/",
) -> DistributedMapOnFailureConfig:
    return DistributedMapOnFailureConfig(
        type=DistributedMapDestinationType.S3,
        include=include
        if include is not None
        else [DistributedMapDestinationInclude.ERROR],
        s3_destination_config=DistributedMapS3DestinationConfig(
            bucket="bucket", key_prefix=key_prefix
        ),
    )


def _update(
    options: DistributedMapOptions | None = None,
    action: OperationAction = OperationAction.START,
    payload: str | None = None,
) -> OperationUpdate:
    return OperationUpdate(
        operation_id="map-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        action=action,
        payload=payload,
        distributed_map_options=options if options is not None else _options(),
    )


def _rejection(update: OperationUpdate, execution: Execution | None = None) -> str:
    with pytest.raises(InvalidParameterValueException) as exc:
        DistributedMapOperationValidator.validate(
            None, update, execution or _execution()
        )
    return exc.value.message


def test_accepts_a_valid_inline_start():
    DistributedMapOperationValidator.validate(None, _update(), _execution())


def test_accepts_a_valid_reader_start():
    options = _options(source=_reader(initial_state='{"page": 1}'))
    DistributedMapOperationValidator.validate(None, _update(options), _execution())


# region Payload and inline size rules


@pytest.mark.parametrize("payload", ["{}", ""])
def test_rejects_a_payload(payload: str):
    assert _rejection(_update(payload=payload)) == (
        "Update for DISTRIBUTED_MAP operation must not set Payload."
    )


def test_rejects_inline_items_whose_json_array_exceeds_one_mib():
    # Each item is within the per-item limit. The array as a whole is not.
    source = DistributedMapSourceConfig.create_inline(["x" * 600_000, "y" * 600_000])
    message = _rejection(_update(_options(source=source)))
    assert message == (
        "Distributed map inline source items size must be less than or equal to "
        "1048576 bytes."
    )


def test_accepts_inline_items_whose_json_array_is_exactly_one_mib():
    # The array text is the item plus two quotes and two brackets.
    source = DistributedMapSourceConfig.create_inline(["x" * 1_048_572])
    DistributedMapOperationValidator.validate(
        None, _update(_options(source=source)), _execution()
    )


def test_measures_inline_items_in_utf8_bytes():
    # 524,287 two-byte characters fit the item length limit and exceed 1 MiB.
    source = DistributedMapSourceConfig.create_inline(["\u00e9" * 524_287])
    message = _rejection(_update(_options(source=source)))
    assert message.startswith("Distributed map inline source items size")


def test_measures_non_ascii_inline_items_unescaped():
    # 1,048,574 bytes as UTF-8. As \u00e9 escapes the array would be 3,145,714 bytes.
    source = DistributedMapSourceConfig.create_inline(["\u00e9" * 524_285])
    DistributedMapOperationValidator.validate(
        None, _update(_options(source=source)), _execution()
    )


def test_measures_inline_items_without_separator_spaces():
    # The compact array is 1,048,573 bytes. A space after each comma adds 262,142.
    source = DistributedMapSourceConfig.create_inline(["x"] * 262_143)
    DistributedMapOperationValidator.validate(
        None, _update(_options(source=source)), _execution()
    )


def test_a_duplicate_start_with_a_payload_gets_the_exists_message():
    current = Operation(
        operation_id="map-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        status=OperationStatus.PENDING,
    )
    with pytest.raises(InvalidParameterValueException) as exc:
        DistributedMapOperationValidator.validate(
            current, _update(payload="{}"), _execution()
        )
    assert exc.value.message == (
        "Cannot start a DISTRIBUTED_MAP operation that already exists."
    )


def test_a_payload_without_options_gets_the_payload_message():
    update = replace(_update(payload="{}"), distributed_map_options=None)
    assert _rejection(update) == (
        "Update for DISTRIBUTED_MAP operation must not set Payload."
    )


def test_oversized_inline_items_with_a_second_source_get_the_mismatch_message():
    source = replace(
        DistributedMapSourceConfig.create_inline(["x" * 600_000, "y" * 600_000]),
        reader_config=_reader().reader_config,
    )
    assert _rejection(_update(_options(source=source))) == (
        "Distributed map Source must contain exactly one source configuration for "
        "its Type."
    )


def test_a_timeout_above_the_maximum_run_duration_passes():
    DistributedMapOperationValidator.validate(
        None, _update(_options(timeout_seconds=2_000_000)), _execution()
    )


# endregion Payload and inline size rules


# region Operation rules


def test_rejects_starting_an_existing_operation():
    current = Operation(
        operation_id="map-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        status=OperationStatus.PENDING,
    )
    with pytest.raises(InvalidParameterValueException) as exc:
        DistributedMapOperationValidator.validate(current, _update(), _execution())
    assert exc.value.message == (
        "Cannot start a DISTRIBUTED_MAP operation that already exists."
    )


def test_rejects_a_start_without_options():
    update = replace(_update(), distributed_map_options=None)
    assert _rejection(update) == (
        "Update for DISTRIBUTED_MAP operation requires DistributedMapOptions."
    )


def test_rejects_an_unknown_source_type():
    source = replace(_options().source, source_type="BOGUS")  # type: ignore[arg-type]
    with pytest.raises(InvalidParameterValueException) as exc:
        DistributedMapOperationValidator.validate(
            None, _update(_options(source=source)), _execution()
        )
    assert exc.value.message == "Invalid distributed map Source Type."


@pytest.mark.parametrize(
    "source",
    [
        DistributedMapSourceConfig(source_type=DistributedMapSourceType.INLINE),
        DistributedMapSourceConfig(
            source_type=DistributedMapSourceType.READER_FUNCTION
        ),
        DistributedMapSourceConfig(source_type=DistributedMapSourceType.S3),
        DistributedMapSourceConfig(
            source_type=DistributedMapSourceType.INLINE,
            inline_source_config=DistributedMapInlineSourceConfig(items=['"a"']),
            reader_config=DistributedMapReaderFunctionSourceConfig(
                function_name="reader"
            ),
        ),
    ],
    ids=["inline-missing", "reader-missing", "s3-missing", "two-configs"],
)
def test_rejects_a_source_without_exactly_one_matching_config(
    source: DistributedMapSourceConfig,
):
    assert _rejection(_update(_options(source=source))) == (
        "Distributed map Source must contain exactly one source configuration "
        "for its Type."
    )


@pytest.mark.parametrize(
    "function_name",
    [
        "proc",
        "proc:prod",
        "proc:$LATEST",
        f"{ACCOUNT}:function:proc",
        f"arn:aws:lambda:us-west-2:{ACCOUNT}:function:proc:1",
        # The processor's account is not checked.
        "arn:aws:lambda:us-west-2:210987654321:function:proc",
    ],
)
def test_accepts_every_processor_function_name_form(function_name: str):
    options = _options(processor=_processor(function_name=function_name))
    DistributedMapOperationValidator.validate(None, _update(options), _execution())


@pytest.mark.parametrize("function_name", ["", "bad name", "proc:bad:qualifier"])
def test_rejects_a_malformed_processor_function_name(function_name: str):
    options = _options(processor=_processor(function_name=function_name))
    assert _rejection(_update(options)) == (
        f"Processor.FunctionName: Invalid function ARN '{function_name}'"
    )


def test_rejects_a_processor_in_another_region():
    name = f"arn:aws:lambda:eu-west-1:{ACCOUNT}:function:proc"
    options = _options(processor=_processor(function_name=name))
    assert _rejection(_update(options)) == (
        "Processor.FunctionName: Functions from 'eu-west-1' are not reachable "
        "in this region ('us-west-2')"
    )


def test_skips_the_region_check_when_the_execution_has_no_region():
    name = f"arn:aws:lambda:eu-west-1:{ACCOUNT}:function:proc"
    options = _options(processor=_processor(function_name=name))
    DistributedMapOperationValidator.validate(
        None, _update(options), _execution(region=None)
    )


def test_rejects_a_malformed_reader_function_name():
    options = _options(source=_reader(function_name="bad name"))
    assert _rejection(_update(options)) == (
        "ReaderFunctionSourceConfig.FunctionName: Invalid function ARN 'bad name'"
    )


def test_rejects_a_reader_in_another_region():
    name = f"arn:aws:lambda:eu-west-1:{ACCOUNT}:function:reader"
    options = _options(source=_reader(function_name=name))
    assert _rejection(_update(options)) == (
        "ReaderFunctionSourceConfig.FunctionName: Functions from 'eu-west-1' are "
        "not reachable in this region ('us-west-2')"
    )


def test_checks_the_reader_before_the_processor():
    options = _options(
        source=_reader(function_name="bad reader"),
        processor=_processor(function_name="bad processor"),
    )
    assert _rejection(_update(options)).startswith(
        "ReaderFunctionSourceConfig.FunctionName: "
    )


def test_rejects_reader_initial_state_over_32_kib_in_utf8_bytes():
    # 16,385 two-byte characters fit the length limit and exceed 32,768 bytes.
    options = _options(source=_reader(initial_state="\u00e9" * 16_385))
    assert _rejection(_update(options)) == (
        "Distributed map reader InitialState size must be less than or equal to "
        "32768 bytes."
    )


def test_accepts_reader_initial_state_of_exactly_32_kib_in_utf8_bytes():
    options = _options(source=_reader(initial_state="\u00e9" * 16_384))
    DistributedMapOperationValidator.validate(None, _update(options), _execution())


@pytest.mark.parametrize(
    "completion",
    [
        DistributedMapCompletionConfig(),
        DistributedMapCompletionConfig(
            tolerated_failure_count=1, tolerated_failure_percentage=10
        ),
        DistributedMapCompletionConfig(minimum_sample_size=5),
        DistributedMapCompletionConfig(
            tolerated_failure_count=1, minimum_sample_size=5
        ),
    ],
    ids=[
        "empty",
        "both-thresholds",
        "sample-size-only",
        "count-with-sample",
    ],
)
def test_rejects_an_invalid_completion_config(
    completion: DistributedMapCompletionConfig,
):
    assert _rejection(_update(_options(completion_config=completion))) == (
        COMPLETION_MESSAGE
    )


@pytest.mark.parametrize(
    "completion",
    [
        DistributedMapCompletionConfig(tolerated_failure_percentage=150),
        DistributedMapCompletionConfig(tolerated_failure_percentage=-0.5),
        DistributedMapCompletionConfig(
            tolerated_failure_percentage=float("nan")  # type: ignore[arg-type]
        ),
        DistributedMapCompletionConfig(tolerated_failure_count=-1),
        DistributedMapCompletionConfig(
            tolerated_failure_percentage=50, minimum_sample_size=0
        ),
        DistributedMapCompletionConfig(tolerated_failure_count=0),
        DistributedMapCompletionConfig(tolerated_failure_percentage=0),
        DistributedMapCompletionConfig(
            tolerated_failure_percentage=50, minimum_sample_size=10
        ),
        DistributedMapCompletionConfig(tolerated_failure_percentage=100),
        DistributedMapCompletionConfig(tolerated_failure_percentage=12.5),
        DistributedMapCompletionConfig(
            tolerated_failure_percentage=50, minimum_sample_size=1
        ),
    ],
    ids=[
        "percentage-above-100",
        "percentage-below-0",
        "nan",
        "negative-count",
        "sample-size-0",
        "count-0",
        "percentage-0",
        "percentage-with-sample-size",
        "percentage-100",
        "fractional-percentage",
        "sample-size-1",
    ],
)
def test_accepts_any_completion_config_value(
    completion: DistributedMapCompletionConfig,
):
    DistributedMapOperationValidator.validate(
        None, _update(_options(completion_config=completion)), _execution()
    )


def _s3_source() -> DistributedMapSourceConfig:
    return DistributedMapSourceConfig(
        source_type=DistributedMapSourceType.S3,
        s3_config=DistributedMapS3SourceConfig(
            source_type=DistributedMapS3SourceType.OBJECT,
            bucket="bucket",
            object_config=DistributedMapS3ObjectConfig(
                key="items.json", fmt=DistributedMapSourceFormat.JSON_LINES
            ),
        ),
    )


def test_rejects_a_valid_s3_source_as_unsupported():
    assert _rejection(_update(_options(source=_s3_source()))) == (
        S3_SOURCE_UNSUPPORTED_MESSAGE
    )


def test_accepts_an_empty_destination():
    destination = DistributedMapDestinationConfig()
    DistributedMapOperationValidator.validate(
        None, _update(_options(destination=destination)), _execution()
    )


def test_rejects_a_non_string_function_name_reaching_the_operation_validator():
    options = _options(processor=_processor(function_name=7))  # type: ignore[arg-type]
    with pytest.raises(InvalidParameterValueException) as exc:
        DistributedMapOperationValidator.validate(None, _update(options), _execution())
    assert exc.value.message == "Processor.FunctionName: Invalid function ARN '7'"


@pytest.mark.parametrize(
    "destination",
    [
        DistributedMapDestinationConfig(on_success=_on_success()),
        DistributedMapDestinationConfig(on_failure=_on_failure()),
    ],
    ids=["OnSuccess", "OnFailure"],
)
def test_rejects_an_s3_destination_as_unsupported(
    destination: DistributedMapDestinationConfig,
):
    assert _rejection(_update(_options(destination=destination))) == (
        S3_DESTINATION_UNSUPPORTED_MESSAGE
    )


# endregion Operation rules


# region Other rules run before the S3 rejections

_OTHER_REGION_PROCESSOR = f"arn:aws:lambda:eu-west-1:{ACCOUNT}:function:proc"
_OTHER_REGION_MESSAGE = (
    "Processor.FunctionName: Functions from 'eu-west-1' are not reachable in "
    "this region ('us-west-2')"
)
_S3_DESTINATION = DistributedMapDestinationConfig(on_success=_on_success())


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        (
            {"processor": _processor(function_name="bad processor")},
            "Processor.FunctionName: Invalid function ARN 'bad processor'",
        ),
        (
            {"processor": _processor(function_name=_OTHER_REGION_PROCESSOR)},
            _OTHER_REGION_MESSAGE,
        ),
        (
            {
                "destination": DistributedMapDestinationConfig(
                    on_success=replace(_on_success(), type="SQS")  # type: ignore[arg-type]
                )
            },
            S3_SOURCE_UNSUPPORTED_MESSAGE,
        ),
        (
            {"completion_config": DistributedMapCompletionConfig()},
            COMPLETION_MESSAGE,
        ),
    ],
    ids=["processor-name", "processor-region", "destination-type", "completion-config"],
)
def test_an_s3_source_gets_the_message_of_the_first_failing_rule(
    changes: dict, message: str
):
    options = _options(source=_s3_source(), **changes)
    assert _rejection(_update(options)) == message


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        (
            {"processor": _processor(function_name=_OTHER_REGION_PROCESSOR)},
            _OTHER_REGION_MESSAGE,
        ),
        (
            {"completion_config": DistributedMapCompletionConfig()},
            COMPLETION_MESSAGE,
        ),
    ],
    ids=["processor-region", "completion-config"],
)
def test_an_s3_destination_gets_the_message_of_the_first_failing_rule(
    changes: dict, message: str
):
    options = _options(destination=_S3_DESTINATION, **changes)
    assert _rejection(_update(options)) == message


def test_the_checkpoint_applies_update_rules_before_the_s3_rejections():
    update = _update(_options(source=_s3_source()), payload="{}")
    with pytest.raises(InvalidParameterValueException) as exc:
        CheckpointValidator.validate_input([update], _execution())
    assert exc.value.message == (
        "Update for DISTRIBUTED_MAP operation must not set Payload."
    )


def test_the_checkpoint_rejects_a_non_start_action_before_the_update_rules():
    update = _update(action=OperationAction.SUCCEED, payload="{}")
    with pytest.raises(InvalidParameterValueException) as exc:
        CheckpointValidator.validate_input([update], _execution())
    assert exc.value.message == "Invalid action for the given operation type."


# endregion Other rules run before the S3 rejections
