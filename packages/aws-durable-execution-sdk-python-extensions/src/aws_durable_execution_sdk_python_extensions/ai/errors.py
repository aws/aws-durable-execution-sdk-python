# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""The errors that the ``decider`` and ``llm`` operations raise.

This module is experimental. Its API can change in any release.

Every error is an :class:`AiError`. The operation raises the same class on the
first run and on every replay:

1. Inside the step, an attempt raises a subclass, such as
   :class:`DeciderError`. The step retry strategy sees that error.
2. When the step fails, the SDK checkpoints the error with the class's
   fully-qualified name as the error type, and its message and data.
3. The SDK raises ``StepError``. It rebuilds the error as ``__cause__`` from
   its registry of error types. This module registers every class with that
   registry.
4. The operation raises a copy of ``__cause__``, from the ``StepError``.

A field such as :attr:`DeciderError.status` is stored in ``data`` as JSON. So
it is the same on replay.

The fully-qualified name is part of the checkpoint format. So the classes must
stay in this module, with these names.
"""

from __future__ import annotations

import json
from typing import Any

from aws_durable_execution_sdk_python.exceptions import (
    DurableOperationError,
    register_operation_error,
)


def _with_field(data: str | None, key: str, value: Any) -> str:
    """Return ``data`` with ``key`` set to ``value``.

    Data that is missing, not JSON, or not an object starts as an empty
    object. So the field is never dropped.
    """
    try:
        fields = json.loads(data) if data is not None else {}
    except ValueError:
        fields = {}
    if not isinstance(fields, dict):
        fields = {}
    fields[key] = value
    return json.dumps(fields)


def _data_field(data: str | None, key: str) -> Any:
    if data is None:
        return None
    try:
        fields = json.loads(data)
    except ValueError:
        return None
    return fields.get(key) if isinstance(fields, dict) else None


class AiError(DurableOperationError):
    """The base class of every error that ``decider`` and ``llm`` raise.

    Experimental. It can change or be removed in any release.
    """


class DeciderError(AiError):
    """The decision model could not be reached, or answered with an error.

    Experimental. It can change or be removed in any release.

    :attr:`status` is the HTTP status when the model answered. It is ``None``
    when the model could not be reached. The step retry strategy sees this
    error. A custom strategy can read :attr:`status`, for example to stop on
    422, the status for an input that does not fit the model's window.
    """

    def __init__(
        self,
        message: str | None = None,
        error_type: str | None = None,
        data: str | None = None,
        stack_trace: list[str] | None = None,
        *,
        status: int | None = None,
    ) -> None:
        if status is not None:
            data = _with_field(data, "status", status)
        super().__init__(
            message=message, error_type=error_type, data=data, stack_trace=stack_trace
        )

    @property
    def status(self) -> int | None:
        """The HTTP status, when the decision model answered."""
        value = _data_field(self.data, "status")
        return value if isinstance(value, int) else None


class DeciderInvalidResponseError(AiError):
    """The decision model answered, but the answer is not usable.

    Experimental. It can change or be removed in any release.

    The reply is not JSON, has the wrong shape, names an option that the
    caller did not offer, or has a score outside the scale. This usually
    means that the server speaks another version of the ``/v1/systemone``
    API.
    """


class LlmStoppedError(AiError):
    """The text model stopped for a reason other than the end of its reply.

    Experimental. It can change or be removed in any release.

    Examples are a guardrail that intervened, a filtered reply, and a reply
    with no stop reason. The reply is not returned. :attr:`stop_reason` is
    the model's stop reason: the Converse ``stopReason`` on Bedrock, or the
    transport's ``stop_reason``. It is ``None`` when the reply has none. A custom
    retry strategy can read it: ``malformed_model_output`` and
    ``malformed_tool_use`` can succeed on a new reply, and the other reasons
    repeat for the same input.
    """

    def __init__(
        self,
        message: str | None = None,
        error_type: str | None = None,
        data: str | None = None,
        stack_trace: list[str] | None = None,
        *,
        stop_reason: str | None = None,
    ) -> None:
        if stop_reason is not None:
            data = _with_field(data, "stop_reason", stop_reason)
            message = message or (
                f'The model stopped with the reason "{stop_reason}". '
                "The reply is not returned."
            )
        super().__init__(
            message=message, error_type=error_type, data=data, stack_trace=stack_trace
        )

    @property
    def stop_reason(self) -> str | None:
        """The model's stop reason, such as ``guardrail_intervened``: the
        Converse ``stopReason`` on Bedrock, or the transport's
        ``stop_reason``."""
        value = _data_field(self.data, "stop_reason")
        return value if isinstance(value, str) else None


class LlmMaxTokensError(AiError):
    """The text model's reply stopped at the ``max_tokens`` limit.

    Experimental. It can change or be removed in any release.

    A retry with the same limit stops at the same place. So raise
    ``max_tokens`` instead.
    """


class LlmGatewayError(AiError):
    """The Amazon Bedrock Gateway could not be reached, or answered with an
    HTTP error.

    Experimental. It can change or be removed in any release.

    :attr:`status` is the HTTP status when the gateway answered. :attr:`refusal`
    is the ``x-amzn-gateway-refusal`` code, such as
    ``gateway_spending_limit_exceeded``. :attr:`retry_after` is the
    ``retry-after`` value in seconds. They are ``None`` when the gateway did
    not send them. A custom retry strategy can read these fields.
    """

    def __init__(
        self,
        message: str | None = None,
        error_type: str | None = None,
        data: str | None = None,
        stack_trace: list[str] | None = None,
        *,
        status: int | None = None,
        refusal: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        if status is not None:
            data = _with_field(data, "status", status)
        if refusal is not None:
            data = _with_field(data, "refusal", refusal)
        if retry_after is not None:
            data = _with_field(data, "retry_after", retry_after)
        super().__init__(
            message=message, error_type=error_type, data=data, stack_trace=stack_trace
        )

    @property
    def status(self) -> int | None:
        """The HTTP status, when the gateway answered."""
        value = _data_field(self.data, "status")
        return value if isinstance(value, int) else None

    @property
    def refusal(self) -> str | None:
        """The ``x-amzn-gateway-refusal`` code, such as
        ``gateway_spending_limit_exceeded``."""
        value = _data_field(self.data, "refusal")
        return value if isinstance(value, str) else None

    @property
    def retry_after(self) -> float | None:
        """The ``retry-after`` value in seconds, when the gateway sent one."""
        value = _data_field(self.data, "retry_after")
        return value if isinstance(value, (int, float)) else None


class LlmGatewayBudgetExceededError(LlmGatewayError):
    """Amazon Bedrock Gateway refused the request because a spend or rate
    limit is used up.

    Experimental. It can change or be removed in any release.

    The gateway answers HTTP 429 and sets
    ``x-amzn-gateway-refusal: gateway_spending_limit_exceeded``. The request
    stays over the limit until the limit refills, so a retry fails. The
    default retry strategy still retries it: pass a ``retry_strategy`` to
    :func:`llm` that stops on this error. :attr:`retry_after` says when to
    try again.
    """


for _error_class in (
    AiError,
    DeciderError,
    DeciderInvalidResponseError,
    LlmStoppedError,
    LlmMaxTokensError,
    LlmGatewayError,
    LlmGatewayBudgetExceededError,
):
    # Each class takes the four keywords that the registry passes: message,
    # error_type, data, and stack_trace.
    register_operation_error(_error_class)
