"""Distributed map operation validator."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Final

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapSourceType,
    Operation,
    OperationAction,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.function_targets import (
    INVALID_FUNCTION_ARN_MESSAGE_FORMAT,
    FunctionTarget,
    parse_function_target,
    payload_size_bytes,
)
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    S3_DESTINATION_UNSUPPORTED_MESSAGE,
    S3_SOURCE_UNSUPPORTED_MESSAGE,
    CompletionTolerance,
)
from aws_durable_execution_sdk_python_testing.dmap.responses import (
    MAX_READER_STATE_BYTES,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)

if TYPE_CHECKING:
    from aws_durable_execution_sdk_python_testing.execution import Execution


VALID_ACTIONS_FOR_DISTRIBUTED_MAP = frozenset(
    [
        OperationAction.START,
    ]
)

MAX_INLINE_ITEMS_SIZE_BYTES: Final[int] = 1_048_576

DISTRIBUTED_MAP_PAYLOAD_SET_MESSAGE: Final[str] = (
    "Update for DISTRIBUTED_MAP operation must not set Payload."
)
INLINE_ITEMS_TOO_LARGE_MESSAGE: Final[str] = (
    "Distributed map inline source items size must be less than or equal to "
    f"{MAX_INLINE_ITEMS_SIZE_BYTES} bytes."
)
DISTRIBUTED_MAP_EXISTS_MESSAGE: Final[str] = (
    "Cannot start a DISTRIBUTED_MAP operation that already exists."
)
DISTRIBUTED_MAP_OPTIONS_REQUIRED_MESSAGE: Final[str] = (
    "Update for DISTRIBUTED_MAP operation requires DistributedMapOptions."
)
INVALID_SOURCE_TYPE_MESSAGE: Final[str] = "Invalid distributed map Source Type."
SOURCE_CONFIG_MISMATCH_MESSAGE: Final[str] = (
    "Distributed map Source must contain exactly one source configuration for its Type."
)
READER_INITIAL_STATE_TOO_LARGE_MESSAGE: Final[str] = (
    "Distributed map reader InitialState size must be less than or equal to "
    f"{MAX_READER_STATE_BYTES} bytes."
)
FUNCTION_IN_OTHER_REGION_MESSAGE_FORMAT: Final[str] = (
    "Functions from '{}' are not reachable in this region ('{}')"
)
PROCESSOR_FUNCTION_NAME_PREFIX: Final[str] = "Processor.FunctionName: "
READER_FUNCTION_NAME_PREFIX: Final[str] = "ReaderFunctionSourceConfig.FunctionName: "


class DistributedMapOperationValidator:
    """Validate supported DISTRIBUTED_MAP handler rules for the local runner."""

    @staticmethod
    def validate(
        current_state: Operation | None,
        update: OperationUpdate,
        execution: Execution,
    ) -> None:
        """Validate a DISTRIBUTED_MAP operation update."""
        match update.action:
            case OperationAction.START:
                if current_state is not None:
                    raise InvalidParameterValueException(DISTRIBUTED_MAP_EXISTS_MESSAGE)
                if update.payload is not None:
                    raise InvalidParameterValueException(
                        DISTRIBUTED_MAP_PAYLOAD_SET_MESSAGE
                    )
                if update.distributed_map_options is None:
                    raise InvalidParameterValueException(
                        DISTRIBUTED_MAP_OPTIONS_REQUIRED_MESSAGE
                    )
                options = update.distributed_map_options
                source = options.source
                configs = {
                    DistributedMapSourceType.INLINE: source.inline_source_config,
                    DistributedMapSourceType.S3: source.s3_config,
                    DistributedMapSourceType.READER_FUNCTION: source.reader_config,
                }
                if source.source_type not in configs:
                    raise InvalidParameterValueException(INVALID_SOURCE_TYPE_MESSAGE)
                present = [t for t, config in configs.items() if config is not None]
                if present != [source.source_type]:
                    raise InvalidParameterValueException(SOURCE_CONFIG_MISMATCH_MESSAGE)
                if source.inline_source_config is not None:
                    # Size the items as one compact UTF-8 JSON array.
                    items_json = json.dumps(
                        source.inline_source_config.items,
                        separators=(",", ":"),
                        ensure_ascii=False,
                    )
                    if payload_size_bytes(items_json) > MAX_INLINE_ITEMS_SIZE_BYTES:
                        raise InvalidParameterValueException(
                            INLINE_ITEMS_TOO_LARGE_MESSAGE
                        )
                if source.reader_config is not None:
                    DistributedMapOperationValidator._validate_function_name(
                        source.reader_config.function_name,
                        READER_FUNCTION_NAME_PREFIX,
                        execution,
                    )
                    initial_state = source.reader_config.initial_state
                    if (
                        initial_state is not None
                        and payload_size_bytes(initial_state) > MAX_READER_STATE_BYTES
                    ):
                        raise InvalidParameterValueException(
                            READER_INITIAL_STATE_TOO_LARGE_MESSAGE
                        )
                DistributedMapOperationValidator._validate_function_name(
                    options.processor.function_name,
                    PROCESSOR_FUNCTION_NAME_PREFIX,
                    execution,
                )
                CompletionTolerance.create(options.completion_config)
                if source.source_type is DistributedMapSourceType.S3:
                    raise InvalidParameterValueException(S3_SOURCE_UNSUPPORTED_MESSAGE)
                if options.destination is not None and (
                    options.destination.on_success is not None
                    or options.destination.on_failure is not None
                ):
                    raise InvalidParameterValueException(
                        S3_DESTINATION_UNSUPPORTED_MESSAGE
                    )

    @staticmethod
    def _validate_function_name(
        function_name: str, prefix: str, execution: Execution
    ) -> None:
        """Reject a malformed function reference or one in another region."""
        if not isinstance(function_name, str):
            raise InvalidParameterValueException(
                prefix + INVALID_FUNCTION_ARN_MESSAGE_FORMAT.format(function_name)
            )
        try:
            target: FunctionTarget = parse_function_target(function_name)
        except ValueError as err:
            raise InvalidParameterValueException(
                prefix + INVALID_FUNCTION_ARN_MESSAGE_FORMAT.format(function_name)
            ) from err
        if (
            target.region is not None
            and execution.region is not None
            and target.region != execution.region
        ):
            raise InvalidParameterValueException(
                prefix
                + FUNCTION_IN_OTHER_REGION_MESSAGE_FORMAT.format(
                    target.region, execution.region
                )
            )
