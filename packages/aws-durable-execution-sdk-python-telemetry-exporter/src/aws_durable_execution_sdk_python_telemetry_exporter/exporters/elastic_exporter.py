# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Elastic (Elasticsearch Index API) Durable Execution Telemetry exporter."""

from __future__ import annotations

import base64
from enum import StrEnum
from typing import Any, Literal
from urllib.parse import quote

from aws_durable_execution_sdk_python_telemetry_exporter.exporters._common import (
    compact_dumps,
    http_send,
)


class ElasticAuth(StrEnum):
    """Authentication method for the index request."""

    # Elastic API key (Elastic Cloud Hosted, Serverless, or self-managed)
    API_KEY = "apiKey"
    # username / password (typically self-managed)
    BASIC = "basic"


# Accepted string inputs, kept in lockstep with the enum values above.
ElasticAuthInput = Literal["apiKey", "basic"]

# Same character set that browsers leave unescaped in URI components.
_DOC_ID_SAFE = "-_.!~*'()"


class ElasticExporter:
    """Indexes each record as one document, keyed by ``executionArn``.

    A later export for the same execution overwrites the document. Supports
    Elastic API key and basic authentication; no Elasticsearch client library
    needed.
    """

    def __init__(
        self,
        endpoint: str,
        index_name: str = "durable-execution-telemetry",
        auth: ElasticAuth | ElasticAuthInput = ElasticAuth.API_KEY,
        api_key: str | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout_ms: int = 10_000,
        max_record_size_bytes: int | None = None,
    ) -> None:
        self.endpoint = endpoint[:-1] if endpoint.endswith("/") else endpoint
        self.index_name = index_name
        self.auth = ElasticAuth(auth)
        if self.auth == ElasticAuth.API_KEY and not api_key:
            msg = "ElasticExporter: auth='apiKey' requires api_key."
            raise ValueError(msg)
        if self.auth == ElasticAuth.BASIC and (username is None or password is None):
            msg = "ElasticExporter: auth='basic' requires username and password."
            raise ValueError(msg)
        self.api_key = api_key
        self.username = username
        self.password = password
        self.timeout_ms = timeout_ms
        self.max_record_size_bytes: int | None = (
            10_000_000 if max_record_size_bytes is None else max_record_size_bytes
        )

    def render(self, record: dict[str, Any]) -> dict[str, Any]:
        return record

    def export(self, record: dict[str, Any]) -> None:
        doc_id = quote(record["executionArn"], safe=_DOC_ID_SAFE)
        url = f"{self.endpoint}/{self.index_name}/_doc/{doc_id}"
        body = compact_dumps(record).encode("utf-8")
        headers: dict[str, str] = {"Content-Type": "application/json"}

        if self.auth == ElasticAuth.BASIC:
            token = base64.b64encode(
                f"{self.username}:{self.password}".encode()
            ).decode("ascii")
            headers["Authorization"] = f"Basic {token}"
        else:
            headers["Authorization"] = f"ApiKey {self.api_key}"

        invalid_header = False
        try:
            status, reason, detail = http_send(
                "PUT", url, headers, body, timeout=self.timeout_ms / 1000
            )
        except ValueError as exc:
            # http.client rejects an invalid header value (for example a key
            # read from a file with a trailing newline) with a ValueError whose
            # text quotes the value. Network errors are OSError, not ValueError.
            if not str(exc).startswith("Invalid header"):
                raise
            invalid_header = True
        if invalid_header:
            # Raised outside the except block so __context__ stays empty too.
            msg = (
                "Elastic request could not be built: the Authorization header "
                "value is not valid in an HTTP header"
            )
            raise RuntimeError(msg) from None
        if not 200 <= status < 300:
            msg = f"Elastic index failed: {status} {reason}"
            if detail:
                msg += f" — {detail[:500]}"
            raise RuntimeError(msg)

    def flush(self) -> None:
        return None
