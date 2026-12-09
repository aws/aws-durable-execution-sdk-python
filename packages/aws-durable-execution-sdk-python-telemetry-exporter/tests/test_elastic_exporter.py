# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for ``ElasticExporter`` against a local HTTP server."""

from __future__ import annotations

import base64
import json
import threading
import time
import traceback
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Iterator
from urllib.parse import quote

import pytest

from aws_durable_execution_sdk_python_telemetry_exporter import (
    ElasticAuth,
    ElasticExporter,
)
from aws_durable_execution_sdk_python_telemetry_exporter.exporters.elastic_exporter import (
    ElasticExporter as ElasticExporterFromModule,
)


def _record(**overrides: Any) -> dict[str, Any]:
    """A complete SUCCEEDED record; keyword arguments override fields."""
    record: dict[str, Any] = {
        "recordType": "DurableExecutionTelemetry",
        "schemaVersion": "1.0",
        "emittedAt": "2026-07-15T12:00:00.000Z",
        "executionArn": (
            "arn:aws:lambda:us-east-1:123456789012:function:fn:$LATEST"
            "/durable-execution/my-exec/inv-1"
        ),
        "executionName": "my-exec",
        "functionName": "fn",
        "functionQualifier": "$LATEST",
        "region": "us-east-1",
        "accountId": "123456789012",
        "status": "SUCCEEDED",
        "startTime": "2026-07-15T11:59:58.000Z",
        "endTime": "2026-07-15T12:00:00.000Z",
        "durationMs": 2000,
        "operations": [
            {
                "id": "op-1",
                "name": "fetch-user",
                "type": "STEP",
                "subType": "Step",
                "status": "SUCCEEDED",
                "durationMs": 12,
            }
        ],
    }
    record.update(overrides)
    return record


@dataclass
class CapturedRequest:
    method: str
    path: str
    headers: dict[str, str]
    body: bytes


@dataclass
class HttpCapture:
    """A local HTTP server that records requests and replies with ``status``."""

    url: str
    requests: list[CapturedRequest] = field(default_factory=list)
    status: int = 200
    response_body: bytes = b""
    delay_seconds: float = 0.0


@pytest.fixture
def http_capture() -> Iterator[HttpCapture]:
    capture = HttpCapture(url="")

    class Handler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            capture.requests.append(
                CapturedRequest(
                    method=self.command,
                    path=self.path,
                    headers={k.lower(): v for k, v in self.headers.items()},
                    body=body,
                )
            )
            if capture.delay_seconds:
                time.sleep(capture.delay_seconds)
            self.send_response(capture.status)
            self.send_header("Content-Length", str(len(capture.response_body)))
            self.end_headers()
            self.wfile.write(capture.response_body)

        do_POST = _handle
        do_PUT = _handle

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    capture.url = f"http://127.0.0.1:{port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield capture
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _compact(record: dict[str, Any]) -> bytes:
    return json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def test_public_import_path_and_defaults() -> None:
    assert ElasticExporter is ElasticExporterFromModule
    exporter = ElasticExporter(endpoint="https://x.es.example.com/", api_key="k")
    assert exporter.endpoint == "https://x.es.example.com"
    assert exporter.index_name == "durable-execution-telemetry"
    assert exporter.auth is ElasticAuth.API_KEY
    assert exporter.max_record_size_bytes == 10_000_000
    record = _record()
    assert exporter.render(record) is record
    exporter.flush()  # no buffering: a no-op
    with pytest.raises(ValueError):
        ElasticExporter(
            endpoint="https://d",
            auth="token",  # type: ignore[arg-type]  # dynamic invalid value
        )


def test_custom_max_record_size_is_kept() -> None:
    exporter = ElasticExporter(
        endpoint="https://d", api_key="k", max_record_size_bytes=1234
    )
    assert exporter.max_record_size_bytes == 1234


def test_api_key_puts_document_keyed_by_encoded_arn(http_capture: HttpCapture) -> None:
    record = _record()
    ElasticExporter(endpoint=f"{http_capture.url}/", api_key="aWQ6a2V5").export(record)

    assert len(http_capture.requests) == 1
    req = http_capture.requests[0]
    assert req.method == "PUT"
    encoded = quote(record["executionArn"], safe="-_.!~*'()")
    assert "$" not in encoded and "/" not in encoded and ":" not in encoded
    assert req.path == f"/durable-execution-telemetry/_doc/{encoded}"
    assert req.headers["content-type"] == "application/json"
    assert req.headers["authorization"] == "ApiKey aWQ6a2V5"
    assert req.body == _compact(record)


def test_explicit_api_key_auth_string_and_custom_index(
    http_capture: HttpCapture,
) -> None:
    ElasticExporter(
        endpoint=http_capture.url,
        index_name="custom-index",
        auth="apiKey",
        api_key="abc",
    ).export(_record())
    req = http_capture.requests[0]
    assert req.path.startswith("/custom-index/_doc/")
    assert req.headers["authorization"] == "ApiKey abc"


def test_basic_auth_sends_encoded_credentials(http_capture: HttpCapture) -> None:
    ElasticExporter(
        endpoint=http_capture.url,
        auth="basic",
        username="elastic",
        password="secret",  # noqa: S106 - test fixture value
    ).export(_record())

    req = http_capture.requests[0]
    expected = "Basic " + base64.b64encode(b"elastic:secret").decode("ascii")
    assert req.headers["authorization"] == expected


def test_basic_auth_ignores_api_key(http_capture: HttpCapture) -> None:
    ElasticExporter(
        endpoint=http_capture.url,
        auth=ElasticAuth.BASIC,
        api_key="ignored",
        username="u",
        password="p",  # noqa: S106 - test fixture value
    ).export(_record())
    assert http_capture.requests[0].headers["authorization"].startswith("Basic ")


def test_non_2xx_raises_with_status_and_detail(http_capture: HttpCapture) -> None:
    http_capture.status = 401
    http_capture.response_body = b'{"error":"security_exception"}'
    exporter = ElasticExporter(endpoint=http_capture.url, api_key="k")
    with pytest.raises(RuntimeError, match=r"Elastic index failed: 401") as info:
        exporter.export(_record())
    assert "security_exception" in str(info.value)


def test_non_2xx_with_empty_body_omits_error_detail(
    http_capture: HttpCapture,
) -> None:
    http_capture.status = 503
    http_capture.response_body = b""
    exporter = ElasticExporter(endpoint=http_capture.url, api_key="k")
    with pytest.raises(RuntimeError) as info:
        exporter.export(_record())
    assert str(info.value) == "Elastic index failed: 503 Service Unavailable"


def test_201_created_is_success(http_capture: HttpCapture) -> None:
    http_capture.status = 201
    ElasticExporter(endpoint=http_capture.url, api_key="k").export(_record())
    assert len(http_capture.requests) == 1


def test_error_detail_is_truncated_to_500_chars(http_capture: HttpCapture) -> None:
    http_capture.status = 500
    http_capture.response_body = b"e" * (100 * 1024)
    exporter = ElasticExporter(endpoint=http_capture.url, api_key="k")
    with pytest.raises(RuntimeError) as info:
        exporter.export(_record())
    message = str(info.value)
    assert message.startswith("Elastic index failed: 500 Internal Server Error — ")
    assert message.endswith("e" * 500)
    assert len(message) < 600


@pytest.mark.parametrize("api_key", [None, ""])
def test_api_key_auth_requires_api_key(api_key: str | None) -> None:
    with pytest.raises(ValueError, match="requires api_key"):
        ElasticExporter(endpoint="https://d", api_key=api_key)


@pytest.mark.parametrize(
    ("username", "password"),
    [(None, None), ("admin", None), (None, "secret")],
)
def test_basic_auth_requires_username_and_password(
    username: str | None, password: str | None
) -> None:
    with pytest.raises(ValueError, match="requires username and password"):
        ElasticExporter(
            endpoint="https://d",
            auth="basic",
            username=username,
            password=password,
        )


@pytest.mark.parametrize("api_key", ["SECRETKEY\n", "SECRET\nKEY", "SECRETKEY\r\n"])
def test_invalid_header_error_does_not_leak_api_key(
    http_capture: HttpCapture, api_key: str
) -> None:
    exporter = ElasticExporter(endpoint=http_capture.url, api_key=api_key)
    with pytest.raises(RuntimeError) as info:
        exporter.export(_record())

    error = info.value
    assert str(error) == (
        "Elastic request could not be built: the Authorization header "
        "value is not valid in an HTTP header"
    )
    assert error.__cause__ is None
    assert error.__context__ is None
    assert error.__suppress_context__ is True
    texts = [
        str(error),
        repr(error),
        "".join(traceback.format_exception(error)),
    ]
    for text in texts:
        assert "SECRET" not in text
    assert http_capture.requests == []


def test_network_error_still_propagates(http_capture: HttpCapture) -> None:
    exporter = ElasticExporter(endpoint="http://127.0.0.1:1", api_key="k")
    with pytest.raises(OSError):
        exporter.export(_record())


def test_timeout_defaults_to_10_seconds() -> None:
    assert ElasticExporter(endpoint="https://d", api_key="k").timeout_ms == 10_000


def test_export_fails_within_timeout_for_a_silent_peer(
    http_capture: HttpCapture,
) -> None:
    http_capture.delay_seconds = 3.0
    exporter = ElasticExporter(endpoint=http_capture.url, api_key="k", timeout_ms=200)
    start = time.monotonic()
    with pytest.raises(TimeoutError):
        exporter.export(_record())
    assert time.monotonic() - start < 2.0


def test_basic_auth_accepts_an_empty_password(http_capture: HttpCapture) -> None:
    ElasticExporter(
        endpoint=http_capture.url,
        auth="basic",
        username="admin",
        password="",
    ).export(_record())
    expected = "Basic " + base64.b64encode(b"admin:").decode("ascii")
    assert http_capture.requests[0].headers["authorization"] == expected
