# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""A decider transport that asks a primary model first and a fallback model
when the primary answer is not confident enough.

:func:`fallback_transport` wraps two :data:`DeciderTransport` callables. It
calls ``primary`` and reads the top option score of the reply. When that score
is below ``min_score``, it sends the same request to ``fallback`` and returns
that reply.

Both calls run inside the caller's step. So a replay returns the checkpointed
answer and calls neither transport.
"""

from __future__ import annotations

from typing import Any

from aws_durable_execution_sdk_python_extensions.ai.decider import _top_option_score
from aws_durable_execution_sdk_python_extensions.ai.transports import (
    DeciderRequest,
    DeciderTransport,
)


def fallback_transport(
    *,
    primary: DeciderTransport,
    fallback: DeciderTransport,
    min_score: float,
) -> DeciderTransport:
    """Return a transport that tries ``primary`` first and calls ``fallback``
    when the primary reply's top option score is below ``min_score``.

    Pass the returned transport to :func:`decider`::

        decide = decider(
            transport=fallback_transport(
                primary=inline_transport("/opt/model"),
                fallback=sagemaker_transport("strands-decider-2b-qwen3-5-v1-2610"),
                min_score=0.8,
            )
        )

    Both transports must accept the same ``/v1/systemone`` request. The
    request, including its ``model`` field, is sent to ``fallback`` unchanged.

    For each answer that the request asks for, the transport finds the top
    option score. A ``noul`` answer uses ``max(noul, 1 - noul)``. A ``choice``
    or ``score`` answer uses the highest value in ``probabilities``; a
    ``score`` answer does not use its ``confidence`` field. The reply's top
    option score is the lowest of its answers' scores. When it is below
    ``min_score``, the transport sends the request to ``fallback`` once and
    returns that reply. The fallback reply is returned as it is, whatever its
    own score.

    A reply with no valid score stays with ``primary``. The transport then
    returns it unchanged, and :func:`decider` parses it normally. This covers
    a missing, non-numeric, or empty ``probabilities`` field, a missing
    ``noul``, a missing answer of a label request, an answer whose type does
    not match its question, and an answer that the decider cannot parse, such
    as a choice outside the options or a score outside the scale. So a
    malformed reply does not become a fallback call. A value in
    ``probabilities`` is valid when it is a finite number and not a boolean.
    Its range is not checked. ``probabilities`` must be non-empty, and every
    value must be valid. Extra or missing option keys are not checked.

    An exception from ``primary`` stops the call, and ``fallback`` is not
    called. An exception from ``fallback`` is raised as it is. The transport
    adds no retry: the step's retry strategy can repeat both calls in a new
    attempt.

    ``min_score`` is from 0 to 1. It is required, and the transport does not
    check it: a value outside that range only changes when the fallback
    fires.

    The transport contract has no cancellation signal. A call that can hang
    needs its own timeout, like every other transport.

    Args:
        primary: The transport to call first, such as a local model.
        fallback: The transport to call when the primary reply's top option
            score is below ``min_score``, such as an external model.
        min_score: The top option score below which ``fallback`` is called,
            from 0 to 1.
    """

    def send(request: DeciderRequest) -> Any:
        response = primary(request)
        score = _top_option_score(request, response)
        if score is not None and score < min_score:
            return fallback(request)
        return response

    return send
