# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""A transport that sends an ``llm`` request through Amazon Bedrock Gateway.

This module is experimental. Its API can change in any release.

The gateway serves the Anthropic Messages API on
``https://bedrock-runtime.<region>.amazonaws.com/gateway/<gatewayId>/anthropic``.
The transport appends ``/v1/messages``. It signs the request with SigV4 for
the ``bedrock`` service, using the AWS SDK credential chain, unless the
configuration carries a bearer credential.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

from aws_durable_execution_sdk_python_extensions.ai.errors import (
    LlmGatewayBudgetExceededError,
    LlmGatewayError,
)
from aws_durable_execution_sdk_python_extensions.ai.llm import (
    DEFAULT_LLM_MODEL_ID,
    LlmReply,
    LlmRequest,
    LlmTransport,
)


_ANTHROPIC_VERSION = "2023-06-01"
"""The Anthropic Messages version that the gateway expects."""

_COMPLETE_STOP_REASONS = frozenset({"end_turn", "stop_sequence"})
"""Anthropic stop reasons that end a complete reply."""

_HOST_REGION = re.compile(r"^bedrock-runtime\.([a-z0-9-]+)\.")


@dataclass(frozen=True, kw_only=True)
class GatewayConfig:
    """Settings for a model behind Amazon Bedrock Gateway, called through the
    Anthropic Messages API.

    Experimental. It can change or be removed in any release.
    """

    endpoint: str
    """The gateway's Anthropic base URL:
    ``https://bedrock-runtime.<region>.amazonaws.com/gateway/<gatewayId>/anthropic``.
    The transport appends ``/v1/messages``."""
    model: str = DEFAULT_LLM_MODEL_ID
    """A model name the gateway serves on Messages, such as an alias or a
    system inference profile ID. A system inference profile ID needs
    ``allow_provider_model_passthrough: true`` in the gateway's policy. A bare
    model ID is refused."""
    region: str | None = None
    """The Region for SigV4. The default is the Region in the endpoint host,
    then ``AWS_REGION``."""
    headers: Mapping[str, str] | None = None
    """Extra HTTP headers. Set ``authorization: Bearer <token>`` or
    ``x-api-key`` to use a bearer credential instead of SigV4. Do not set both
    a bearer header and AWS credentials."""
    bearer_token: str | None = None
    """An Amazon Bedrock API key or identity-provider token. The transport
    sends it as ``Authorization: Bearer <token>`` and does not sign the
    request. It wins over an ``authorization`` header."""
    credentials: Any = None
    """Static AWS credentials, or a callable that returns them. The default is
    the AWS SDK credential chain through ``session``."""
    session: Any = None
    """A boto3 session that supplies the credentials and Region. The default
    is a new session."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Refuses redirects. A redirect would send the signed headers to another
    server."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def _parse_endpoint(endpoint: str) -> urllib.parse.SplitResult:
    """Parse the gateway's Anthropic base URL.

    Raises:
        TypeError: When it is not an absolute ``http:`` or ``https:`` URL, or
            when it holds a user name or password.
    """
    url = urllib.parse.urlsplit(endpoint) if isinstance(endpoint, str) else None
    if url is None or url.scheme not in {"http", "https"} or not url.hostname:
        msg = "The gateway endpoint must be an absolute http: or https: URL."
        raise TypeError(msg)
    if url.username or url.password:
        msg = (
            "The gateway endpoint must not contain credentials. "
            "Pass them in headers or bearer_token instead."
        )
        raise TypeError(msg)
    return url


def _messages_url(url: urllib.parse.SplitResult) -> urllib.parse.SplitResult:
    """Append the Anthropic Messages path unless the endpoint already has it."""
    path = url.path.rstrip("/")
    if not path.endswith("/v1/messages"):
        path = f"{path}/v1/messages"
    # A fragment is never sent. It is dropped so it is not signed.
    return url._replace(path=path, fragment="")


def _has_header(headers: Mapping[str, str], name: str) -> bool:
    return any(key.lower() == name for key in headers)


def _remove_header(headers: dict[str, str], name: str) -> None:
    for key in list(headers):
        if key.lower() == name:
            del headers[key]


def _region_for(
    config: GatewayConfig, url: urllib.parse.SplitResult, session: Any
) -> str | None:
    match = _HOST_REGION.match(url.hostname or "")
    return (
        config.region
        or (match.group(1) if match else None)
        or (session.region_name if session is not None else None)
        or os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
    )


def _credentials_for(config: GatewayConfig, session: Any) -> Any:
    """Return frozen credentials from the config or the session."""
    configured = config.credentials
    credentials = configured() if callable(configured) else configured
    if credentials is None:
        if session is None:
            import boto3

            session = boto3.Session()
        credentials = session.get_credentials()
    if credentials is None:
        msg = (
            "The gateway transport could not find AWS credentials. "
            "Set credentials, set a bearer_token, or configure the AWS SDK "
            "credential chain."
        )
        raise LlmGatewayError(msg)
    freeze = getattr(credentials, "get_frozen_credentials", None)
    return freeze() if freeze is not None else credentials


def _signed_request(
    url: str, body: bytes, headers: Mapping[str, str], credentials: Any, region: str
) -> urllib.request.Request:
    """Build a request with a SigV4 signature for the ``bedrock`` service."""
    request = AWSRequest(method="POST", url=url, data=body, headers=dict(headers))
    SigV4Auth(credentials, "bedrock", region).add_auth(request)
    return urllib.request.Request(  # noqa: S310 - the scheme is checked
        url,
        data=body,
        headers=dict(request.headers),
        method="POST",
    )


def _status_error(
    where: str,
    status: int,
    headers: Any,
    body: bytes,
) -> LlmGatewayError:
    """Return the error for an HTTP error status, with the status and the
    gateway's refusal fields."""
    text = body.decode(errors="replace")[:200]
    refusal = headers.get("x-amzn-gateway-refusal")
    retry_after = headers.get("retry-after")
    try:
        retry_seconds = float(retry_after) if retry_after is not None else None
    except ValueError:
        retry_seconds = None
    if 300 <= status < 400:
        message = (
            f"The gateway at {where} answered HTTP {status}. "
            "Redirects are not followed."
        )
    else:
        message = f"The gateway at {where} answered HTTP {status}: {text}"
    if status == 429 and refusal == "gateway_spending_limit_exceeded":
        return LlmGatewayBudgetExceededError(
            message=(
                f"The gateway at {where} refused the request because a spend "
                f"or rate limit is used up: {text}"
            ),
            status=status,
            refusal=refusal,
            retry_after=retry_seconds,
        )
    return LlmGatewayError(
        message=message, status=status, refusal=refusal, retry_after=retry_seconds
    )


def gateway_transport(config: GatewayConfig) -> LlmTransport:
    """Return a transport that sends each ``ask`` request to a model through
    Amazon Bedrock Gateway, using the Anthropic Messages API.

    Experimental. It can change or be removed in any release.

    The gateway must have an active policy that serves ``config.model`` on
    Messages. Use a model name from the gateway's
    ``GET .../anthropic/v1/models`` list, such as an alias. A system inference
    profile ID, including the default, needs
    ``allow_provider_model_passthrough: true`` in the gateway's policy. A bare
    model ID is refused.

    By default the transport signs each request with SigV4 for the
    ``bedrock`` service, using the AWS SDK credential chain. The function's
    role needs ``bedrock:InvokeModel`` on the gateway and on the model, and
    ``bedrock:ListGatewayModels`` to list models.

    Set ``bearer_token`` for an Amazon Bedrock API key or an
    identity-provider token, or pass the same credential in ``headers`` as
    ``authorization`` or ``x-api-key``. The transport then does not sign the
    request. A gateway takes one credential: do not set a bearer header and
    AWS credentials at once.

    Anthropic's ``end_turn`` and ``stop_sequence`` become ``"end"``, and
    ``max_tokens`` becomes ``"max_tokens"``. Every other stop reason passes
    through, and a reply with none has ``stop_reason=None``.

    A gateway spend or rate limit refusal is HTTP 429 with
    ``x-amzn-gateway-refusal: gateway_spending_limit_exceeded``. The transport
    turns it into :class:`LlmGatewayBudgetExceededError`. The default retry
    strategy retries it, and the limit stays used up until it refills, so pass
    a ``retry_strategy`` to :func:`llm` that stops on it. Other HTTP errors
    become :class:`LlmGatewayError`.

    The transport does not follow redirects and does not check its arguments.
    The gateway rejects a request it cannot serve. This transport does not
    support streaming.

    Example::

        model = llm(
            gateway_transport(
                GatewayConfig(
                    endpoint=(
                        "https://bedrock-runtime.us-east-1.amazonaws.com"
                        "/gateway/gw_EXAMPLE/anthropic"
                    ),
                    model="claude-latest",
                )
            )
        )

    Args:
        config: The endpoint, the model, and the credentials.
    """
    url = _messages_url(_parse_endpoint(config.endpoint))
    where = f"{url.scheme}://{url.netloc}{url.path}"
    href = urllib.parse.urlunsplit(url)
    # One session supplies both the Region and the credentials, so a Region
    # in the shared config file works.
    session = config.session
    headers = {
        "content-type": "application/json",
        "anthropic-version": _ANTHROPIC_VERSION,
        **(config.headers or {}),
    }
    if config.bearer_token is not None:
        _remove_header(headers, "authorization")
        headers["authorization"] = f"Bearer {config.bearer_token}"
    # The gateway takes exactly one credential. A bearer header means the
    # caller supplies the credential, so SigV4 is skipped.
    use_sigv4 = (
        config.bearer_token is None
        and not _has_header(headers, "authorization")
        and not _has_header(headers, "x-api-key")
    )
    if use_sigv4 and session is None:
        import boto3

        session = boto3.Session()
    region = _region_for(config, url, session)

    def send(request: LlmRequest) -> LlmReply:
        body = json.dumps(
            {
                "model": config.model,
                "max_tokens": request.max_tokens,
                "system": request.system,
                "messages": [{"role": "user", "content": request.prompt}],
            },
            ensure_ascii=False,
        ).encode()
        try:
            if use_sigv4:
                if region is None:
                    raise LlmGatewayError(
                        f"The gateway at {where} has no Region. Set region, or use "
                        "an endpoint that names it."
                    )
                http_request = _signed_request(
                    href,
                    body,
                    headers,
                    _credentials_for(config, session),
                    region,
                )
            else:
                http_request = urllib.request.Request(  # noqa: S310 - the scheme is checked
                    href,
                    data=body,
                    headers=headers,
                    method="POST",
                )
            with _OPENER.open(http_request) as response:
                response_body = response.read()
        except urllib.error.HTTPError as error:
            try:
                error_body = error.read()
            except (OSError, http.client.HTTPException):
                error_body = b""
            raise _status_error(where, error.code, error.headers, error_body) from error
        except LlmGatewayError:
            raise
        except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
            # The cause's message can repeat the full URL, and the message is
            # checkpointed. So the message names only the cause's type.
            reason = getattr(error, "reason", error)
            raise LlmGatewayError(
                message=(
                    f"The gateway at {where} could not be reached "
                    f"({type(reason).__name__})."
                )
            ) from error
        except Exception as error:
            # Credentials, signing, and header construction can fail with a
            # message that holds a secret, such as credential_process stderr
            # or an invalid header value. Keep only the exception type.
            raise LlmGatewayError(
                message=(
                    f"The gateway at {where} could not be called "
                    f"({type(error).__name__})."
                )
            ) from error
        try:
            reply = json.loads(response_body)
        except ValueError as error:
            raise LlmGatewayError(
                message=(f"The gateway at {where} answered, but its reply is not JSON.")
            ) from error
        content = reply.get("content", []) if isinstance(reply, dict) else []
        stop_reason = reply.get("stop_reason") if isinstance(reply, dict) else None
        return LlmReply(
            text="".join(
                block.get("text", "")
                for block in content
                if isinstance(block, dict) and block.get("type") == "text"
            ),
            stop_reason=(
                "end"
                if stop_reason in _COMPLETE_STOP_REASONS
                else "max_tokens"
                if stop_reason == "max_tokens"
                else stop_reason
            ),
        )

    return send
