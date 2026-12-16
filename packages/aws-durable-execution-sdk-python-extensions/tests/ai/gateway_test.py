# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Tests for the Amazon Bedrock Gateway transport."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest
from botocore.credentials import Credentials
from botocore.exceptions import CredentialRetrievalError

from aws_durable_execution_sdk_python.lambda_service import ErrorObject
from aws_durable_execution_sdk_python_extensions.ai import (
    DEFAULT_LLM_MODEL_ID,
    GatewayConfig,
    LlmGatewayBudgetExceededError,
    LlmGatewayError,
    LlmReply,
    LlmRequest,
    gateway_transport,
)


REQUEST = LlmRequest(system="Answer only.", prompt="Question?", max_tokens=64)


class _Handler(BaseHTTPRequestHandler):
    """Records each POST and answers with the server's queued reply."""

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        self.server.requests.append(  # type: ignore[attr-defined]
            (self.path, dict(self.headers), body)
        )
        reply = self.server.reply  # type: ignore[attr-defined]
        self.send_response(reply["status"])
        for name, value in reply.get("headers", {}).items():
            self.send_header(name, value)
        self.send_header("content-type", "application/json")
        self.end_headers()
        self.wfile.write(reply["body"])

    def log_message(self, *args: Any) -> None:
        pass


@pytest.fixture
def server() -> Any:
    httpd = HTTPServer(("127.0.0.1", 0), _Handler)
    httpd.requests = []  # type: ignore[attr-defined]
    httpd.reply = {"status": 200, "body": b"{}"}  # type: ignore[attr-defined]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield httpd
    httpd.shutdown()
    thread.join()
    httpd.server_close()


@pytest.fixture
def endpoint(server: Any) -> str:
    return f"http://127.0.0.1:{server.server_port}/gateway/gw_test/anthropic"


def answer(server: Any, **fields: Any) -> None:
    body = {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "text", "text": "Hello"}],
        "stop_reason": "end_turn",
        **fields,
    }
    server.reply = {"status": 200, "body": json.dumps(body).encode()}


def call(endpoint: str, **settings: Any) -> LlmReply:
    config = GatewayConfig(endpoint=endpoint, bearer_token="token", **settings)
    return gateway_transport(config)(REQUEST)


def header(headers: dict[str, str], name: str) -> str:
    return next(value for key, value in headers.items() if key.lower() == name)


def test_posts_an_anthropic_messages_request_and_returns_the_text(
    server: Any, endpoint: str
) -> None:
    server.reply = {
        "status": 200,
        "body": json.dumps(
            {
                "content": [
                    {"type": "text", "text": "Hello"},
                    {"type": "thinking", "thinking": "hidden"},
                    {"type": "text", "text": " world"},
                ],
                "stop_reason": "end_turn",
            }
        ).encode(),
    }

    reply = call(endpoint, model="claude-latest")

    assert reply == LlmReply(text="Hello world", stop_reason="end")
    [(path, headers, body)] = server.requests
    assert path == "/gateway/gw_test/anthropic/v1/messages"
    assert json.loads(body) == {
        "model": "claude-latest",
        "max_tokens": 64,
        "system": "Answer only.",
        "messages": [{"role": "user", "content": "Question?"}],
    }
    assert header(headers, "authorization") == "Bearer token"
    assert header(headers, "anthropic-version") == "2023-06-01"
    assert header(headers, "content-type") == "application/json"


def test_uses_the_default_model_when_none_is_set(server: Any, endpoint: str) -> None:
    answer(server)

    call(endpoint)

    [(_, _, body)] = server.requests
    assert json.loads(body)["model"] == DEFAULT_LLM_MODEL_ID


@pytest.mark.parametrize(
    ("raw", "mapped"),
    [
        ("end_turn", "end"),
        ("stop_sequence", "end"),
        ("max_tokens", "max_tokens"),
        ("refusal", "refusal"),
    ],
)
def test_maps_the_stop_reason(
    server: Any, endpoint: str, raw: str, mapped: str
) -> None:
    answer(server, stop_reason=raw)

    assert call(endpoint).stop_reason == mapped


def test_a_missing_stop_reason_becomes_none(server: Any, endpoint: str) -> None:
    server.reply = {
        "status": 200,
        "body": json.dumps({"content": [{"type": "text", "text": "x"}]}).encode(),
    }

    assert call(endpoint).stop_reason is None


def test_signs_with_sigv4_and_the_supplied_credentials(
    server: Any, endpoint: str
) -> None:
    answer(server)
    credentials = Credentials("AKID", "SECRET", token="SESSION")
    transport = gateway_transport(
        GatewayConfig(
            endpoint=endpoint,
            model="claude-latest",
            region="us-east-1",
            credentials=credentials,
        )
    )

    transport(REQUEST)

    [(_, headers, _)] = server.requests
    authorization = headers["Authorization"]
    assert authorization.startswith("AWS4-HMAC-SHA256 Credential=AKID/")
    assert "/us-east-1/bedrock/aws4_request" in authorization
    assert "Signature=" in authorization
    assert headers["X-Amz-Security-Token"] == "SESSION"
    assert headers["X-Amz-Date"]


def test_does_not_sign_when_headers_carry_an_api_key(
    server: Any, endpoint: str
) -> None:
    answer(server)
    transport = gateway_transport(
        GatewayConfig(endpoint=endpoint, headers={"x-api-key": "key"})
    )

    transport(REQUEST)

    [(_, headers, _)] = server.requests
    assert "authorization" not in {key.lower() for key in headers}
    assert header(headers, "x-api-key") == "key"


def test_does_not_sign_when_headers_carry_a_bearer_token(
    server: Any, endpoint: str
) -> None:
    answer(server)

    def fail_credentials() -> Credentials:
        msg = "credentials must not be resolved"
        raise AssertionError(msg)

    transport = gateway_transport(
        GatewayConfig(
            endpoint=endpoint,
            headers={"authorization": "Bearer header-token"},
            credentials=fail_credentials,
        )
    )

    transport(REQUEST)

    [(_, headers, _)] = server.requests
    assert header(headers, "authorization") == "Bearer header-token"
    assert "x-amz-date" not in {key.lower() for key in headers}


def test_an_endpoint_that_already_has_messages_and_a_query(
    server: Any, endpoint: str
) -> None:
    answer(server)
    transport = gateway_transport(
        GatewayConfig(
            endpoint=f"{endpoint}/v1/messages/?a=hello%20world&b=2",
            bearer_token="token",
        )
    )

    transport(REQUEST)

    [(path, _, _)] = server.requests
    assert path == ("/gateway/gw_test/anthropic/v1/messages?a=hello%20world&b=2")


def test_an_invalid_header_is_wrapped_without_its_value(
    server: Any, endpoint: str
) -> None:
    with pytest.raises(LlmGatewayError) as caught:
        gateway_transport(
            GatewayConfig(endpoint=endpoint, bearer_token="LEAK_MARKER_R1\n")
        )(REQUEST)

    wire = json.dumps(ErrorObject.from_exception(caught.value).to_dict(), default=str)
    assert type(caught.value) is LlmGatewayError
    assert "LEAK_MARKER_R1" not in wire
    assert "ValueError" in str(caught.value)


def test_a_credential_failure_is_wrapped_without_its_message(
    server: Any, endpoint: str
) -> None:
    def fail_credentials() -> Credentials:
        raise CredentialRetrievalError(provider="process", error_msg="LEAK_MARKER_R1")

    transport = gateway_transport(
        GatewayConfig(
            endpoint=endpoint,
            region="us-east-1",
            credentials=fail_credentials,
        )
    )

    with pytest.raises(LlmGatewayError) as caught:
        transport(REQUEST)

    wire = json.dumps(ErrorObject.from_exception(caught.value).to_dict(), default=str)
    assert type(caught.value) is LlmGatewayError
    assert "LEAK_MARKER_R1" not in wire
    assert "CredentialRetrievalError" in str(caught.value)


def test_the_default_boto3_session_region_is_used(
    server: Any,
    endpoint: str,
    tmp_path: Any,
    monkeypatch: Any,
) -> None:
    config = tmp_path / "config"
    config.write_text("[default]\nregion = eu-west-1\n")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    for name in (
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
    ):
        monkeypatch.delenv(name, raising=False)
    answer(server)
    transport = gateway_transport(
        GatewayConfig(
            endpoint=endpoint,
            credentials=Credentials("AKID", "SECRET"),
        )
    )

    transport(REQUEST)

    [(_, headers, _)] = server.requests
    assert "/eu-west-1/bedrock/aws4_request" in headers["Authorization"]


def test_a_spend_limit_refusal_becomes_a_budget_error(
    server: Any, endpoint: str
) -> None:
    server.reply = {
        "status": 429,
        "headers": {
            "x-amzn-gateway-refusal": "gateway_spending_limit_exceeded",
            "retry-after": "3600",
        },
        "body": json.dumps(
            {
                "type": "error",
                "error": {
                    "type": "rate_limit_error",
                    "message": (
                        "gateway_spending_limit_exceeded: retry after 2026-12-17"
                    ),
                },
            }
        ).encode(),
    }

    with pytest.raises(LlmGatewayBudgetExceededError) as caught:
        call(endpoint)

    assert isinstance(caught.value, LlmGatewayError)
    assert caught.value.status == 429
    assert caught.value.refusal == "gateway_spending_limit_exceeded"
    assert caught.value.retry_after == 3600
    assert "gateway_spending_limit_exceeded" in str(caught.value)


def test_other_http_errors_keep_their_status(server: Any, endpoint: str) -> None:
    server.reply = {"status": 500, "body": b"gateway failed"}

    with pytest.raises(LlmGatewayError) as caught:
        call(endpoint)

    assert not isinstance(caught.value, LlmGatewayBudgetExceededError)
    assert caught.value.status == 500
    assert "gateway failed" in str(caught.value)


def test_redirects_are_not_followed(server: Any, endpoint: str) -> None:
    server.reply = {"status": 302, "body": b""}

    with pytest.raises(LlmGatewayError) as caught:
        call(endpoint)

    assert caught.value.status == 302
    assert "Redirects are not followed" in str(caught.value)


def test_an_endpoint_with_credentials_is_refused(endpoint: str) -> None:
    with pytest.raises(TypeError, match="must not contain credentials"):
        gateway_transport(
            GatewayConfig(
                endpoint="https://user:secret@example.com/gateway/gw/anthropic"
            )
        )
