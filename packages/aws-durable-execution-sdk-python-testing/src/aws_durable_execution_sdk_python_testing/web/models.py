"""HTTP request/response data models and utilities for the web runner."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Protocol

from aws_durable_execution_sdk_python_testing.exceptions import (
    AwsApiException,
    InvalidParameterValueException,
)

# Removed deprecated imports from web.errors
from aws_durable_execution_sdk_python_testing.web.routes import Route
from aws_durable_execution_sdk_python_testing.web.serialization import (
    AwsRestJsonDeserializer,
    JSONSerializer,
    Serializer,
)


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HTTPRequest:
    """HTTP request with the original body bytes."""

    method: str
    path: Route
    headers: dict[str, str]
    query_params: dict[str, list[str]]
    body: bytes
    _operation_name: str | None = None

    @classmethod
    def from_bytes(
        cls,
        body_bytes: bytes,
        operation_name: str | None = None,
        method: str = "POST",
        path: Route | None = None,
        headers: dict[str, str] | None = None,
        query_params: dict[str, list[str]] | None = None,
    ) -> HTTPRequest:
        """Keep the original body until a handler needs a dictionary."""
        if headers is None:
            headers = {}
        if query_params is None:
            query_params = {}
        if path is None:
            path = Route.from_string("")

        return cls(
            method=method,
            path=path,
            headers=headers,
            query_params=query_params,
            body=body_bytes,
            _operation_name=operation_name,
        )

    def body_to_dict(self) -> dict[str, Any]:
        """Deserialize a JSON request, trying the AWS operation first if supplied."""
        if self.method == "GET":
            return {}

        aws_error = None
        if self._operation_name:
            try:
                deserializer = AwsRestJsonDeserializer.create(self._operation_name)
                return deserializer.from_bytes(self.body)
            except InvalidParameterValueException as e:
                aws_error = e
                logger.warning(
                    "AWS deserialization failed for %s, falling back to JSON: %s",
                    self._operation_name,
                    e,
                )
        elif not self.body:
            return {}

        try:
            return json.loads(self.body.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            msg = f"JSON deserialization failed: {e}"
            if aws_error is not None:
                msg = f"Both AWS and JSON deserialization failed: AWS error: {aws_error}, JSON error: {e}"
            raise InvalidParameterValueException(msg) from e


@dataclass(frozen=True)
class HTTPResponse:
    """HTTP response data model with dict body and serialization capabilities."""

    status_code: int
    headers: dict[str, str]
    body: dict[str, Any]
    serializer: Serializer = JSONSerializer()

    def body_to_bytes(self) -> bytes:
        """Convert response dict body to bytes for HTTP transmission.

        Returns:
            bytes: Serialized response body

        Raises:
            InvalidParameterValueException: If serialization fails with both AWS and JSON methods
        """
        result = self.serializer.to_bytes(data=self.body)
        logger.debug("Serialized result - before: %s, after: %s", self.body, result)
        return result

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        status_code: int = 200,
        headers: dict[str, str] | None = None,
    ) -> HTTPResponse:
        """Create HTTPResponse from dict data.

        Args:
            data: Response data as dictionary
            status_code: HTTP status code (default: 200)
            headers: HTTP headers (default: empty dict)

        Returns:
            HTTPResponse: Response with dict body
        """
        if headers is None:
            headers = {}

        return cls(status_code=status_code, headers=headers, body=data)

    @staticmethod
    def create_json(
        status_code: int,
        data: dict[str, Any],
        additional_headers: dict[str, str] | None = None,
    ) -> HTTPResponse:
        """Create a JSON HTTP response.

        Args:
            status_code: HTTP status code
            data: Data to serialize as JSON
            additional_headers: Optional additional headers to include

        Returns:
            HTTPResponse: The HTTP response with dict body
        """
        headers = {"Content-Type": "application/json"}
        if additional_headers:
            headers.update(additional_headers)

        return HTTPResponse(status_code=status_code, headers=headers, body=data)

    # Removed deprecated create_error method - use create_error_from_exception instead

    @staticmethod
    def create_error_from_exception(aws_exception: AwsApiException) -> HTTPResponse:
        """Create AWS-compliant error response from AwsApiException.

        Args:
            aws_exception: The AWS API exception to convert to HTTP response

        Returns:
            HTTPResponse: The HTTP error response with AWS-compliant format
        """
        if not isinstance(aws_exception, AwsApiException):
            msg = f"Expected AwsApiException, got {type(aws_exception)}"
            raise TypeError(msg)

        # Use exception's http_status_code and to_dict() method
        # This removes the wrapper "error" object to match AWS format
        error_data = aws_exception.to_dict()
        return HTTPResponse.create_json(aws_exception.http_status_code, error_data)

    @staticmethod
    def create_empty(
        status_code: int, additional_headers: dict[str, str] | None = None
    ) -> HTTPResponse:
        """Create an empty HTTP response.

        Args:
            status_code: HTTP status code
            additional_headers: Optional additional headers to include

        Returns:
            HTTPResponse: The HTTP response with empty dict body
        """
        headers = {}
        if additional_headers:
            headers.update(additional_headers)

        return HTTPResponse(status_code=status_code, headers=headers, body={})


class OperationHandler(Protocol):
    """Protocol for handling HTTP operations with strongly-typed paths."""

    def handle(self, parsed_route: Route, request: HTTPRequest) -> HTTPResponse:
        """Handle an HTTP request and return an HTTP response.

        Args:
            parsed_route: The strongly-typed route object
            request: The HTTP request data

        Returns:
            HTTPResponse: The HTTP response to send to the client
        """
        ...  # pragma: no cover
