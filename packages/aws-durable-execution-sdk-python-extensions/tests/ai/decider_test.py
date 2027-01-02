# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Tests for the decider operations, run on the local test runner."""

from __future__ import annotations

import copy
import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.retries import RetryDecision

from aws_durable_execution_sdk_python_extensions.ai import (
    DeciderError,
    DeciderRequest,
    decider,
    fallback_transport,
)


def answers(values: dict[str, Any]) -> dict[str, Any]:
    """A ``/v1/systemone`` reply with these answers."""
    return {
        "model": "fake",
        "answers": values,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }


def noul(probability: float) -> dict[str, Any]:
    return {"type": "noul", "noul": probability}


def choice(name: Any, probabilities: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "type": "choice",
        "choice": name,
        "probabilities": {} if probabilities is None else probabilities,
        "confidence": 0.9,
    }


def score(position: Any, probabilities: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "type": "score",
        "score": position,
        "legend": {},
        "probabilities": {} if probabilities is None else probabilities,
    }


class FakeDecider:
    """A transport that records requests and answers from a list.

    Each reply is a dict to return, or an exception to raise.
    """

    def __init__(self, *replies: Any) -> None:
        self.replies = list(replies)
        self.requests: list[DeciderRequest] = []

    def __call__(self, request: DeciderRequest) -> Any:
        self.requests.append(copy.deepcopy(request))
        reply = self.replies.pop(0)
        if isinstance(reply, BaseException):
            raise reply
        return reply


def no_retry(error: Exception, attempt: int) -> RetryDecision:
    return RetryDecision.no_retry()


def steps(result: Any) -> list[tuple[str | None, str | None]]:
    """The name and subtype of each top-level operation."""
    return [(operation.name, operation.sub_type) for operation in result.operations]


WAIT_LIMIT = 20
"""Seconds that a test of an unreachable endpoint may take."""


def test_check_answers_yes_at_the_threshold_and_records_one_step(run_ai: Any) -> None:
    fake = FakeDecider(answers({"answer": noul(0.5)}), answers({"answer": noul(0.49)}))
    decide = decider(transport=fake)

    value, result = run_ai(
        lambda context: [
            decide.check(context, "Is it urgent?", "help"),
            decide.check(context, "Is it urgent?", {"body": "help"}, name="second"),
        ]
    )

    assert value == {"result": [True, False]}
    assert steps(result) == [
        ("decider.check", "DeciderCheck"),
        ("second", "DeciderCheck"),
    ]
    assert fake.requests[0] == {
        "model": "strands-decider-latest",
        "state": "help",
        "questions": {"answer": {"type": "noul", "instructions": "Is it urgent?"}},
    }
    # A non-string input is sent as JSON.
    assert fake.requests[1]["state"] == '{"body": "help"}'


def test_check_uses_the_configured_threshold_and_model(run_ai: Any) -> None:
    fake = FakeDecider(answers({"answer": noul(0.6)}))
    decide = decider(transport=fake, threshold=0.7, model="hobson-latest")

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {"result": False}
    assert fake.requests[0]["model"] == "hobson-latest"


def test_classify_returns_the_callers_spelling(run_ai: Any) -> None:
    fake = FakeDecider(answers({"answer": choice(" BILLING ")}))
    decide = decider(transport=fake)

    value, result = run_ai(
        lambda context: decide.classify(
            context, "Which team?", ["Billing", "Sales"], "x"
        )
    )

    assert value == {"result": "Billing"}
    assert steps(result) == [("decider.classify", "DeciderClassify")]
    assert fake.requests[0]["questions"] == {
        "answer": {
            "type": "choice",
            "instructions": "Which team?",
            "criteria": {"Billing": None, "Sales": None},
        }
    }


def test_label_asks_one_question_per_choice_and_keeps_their_order(run_ai: Any) -> None:
    fake = FakeDecider(answers({"o0": noul(0.9), "o1": noul(0.1), "o2": noul(0.8)}))
    decide = decider(transport=fake)

    value, result = run_ai(
        lambda context: decide.label(
            context, "Topics?", ["refund", "bug", "praise"], "x"
        )
    )

    assert value == {"result": ["refund", "praise"]}
    assert steps(result) == [("decider.label", "DeciderLabel")]
    assert fake.requests[0]["questions"]["o1"] == {
        "type": "noul",
        "instructions": "Topics?\nDoes this label apply: bug",
    }


@pytest.mark.parametrize(
    ("position", "expected"), [(0, 0.0), (1, 0.5), (2, 1.0), (2.005, 1.0)]
)
def test_score_maps_the_position_to_zero_to_one(
    run_ai: Any, position: float, expected: float
) -> None:
    fake = FakeDecider(answers({"answer": score(position)}))
    decide = decider(transport=fake)

    value, result = run_ai(
        lambda context: decide.score(
            context, "How angry?", ["calm", "upset", "furious"], "x"
        )
    )

    assert value == {"result": expected}
    assert steps(result) == [("decider.score", "DeciderScore")]
    assert fake.requests[0]["questions"]["answer"]["criteria"] == [
        "calm",
        "upset",
        "furious",
    ]


@pytest.mark.parametrize(
    ("reply", "call"),
    [
        ("not a dict", "check"),
        ({"answers": None}, "check"),
        (answers({"answer": {"type": "choice", "noul": 0.9}}), "check"),
        (answers({"answer": {"type": "noul", "noul": True}}), "check"),
        (answers({"answer": {"type": "noul", "noul": float("inf")}}), "check"),
        (answers({"answer": noul(0.9)}), "classify"),
        (answers({"answer": choice("other")}), "classify"),
        (answers({"answer": score(3)}), "score"),
        (answers({"answer": score(-0.5)}), "score"),
    ],
)
def test_an_unusable_reply_raises_decider_invalid_response_error(
    run_ai: Any, reply: Any, call: str
) -> None:
    decide = decider(transport=FakeDecider(reply), retry_strategy=no_retry)

    def body(context: Any) -> Any:
        if call == "classify":
            return decide.classify(context, "Q?", ["a", "b"], "x")
        if call == "score":
            return decide.score(context, "Q?", ["low", "high"], "x")
        return decide.check(context, "Q?", "x")

    value, _ = run_ai(body)

    assert value["error"] == "DeciderInvalidResponseError"


def test_a_failed_step_raises_the_same_class_with_its_status(run_ai: Any) -> None:
    error = DeciderError(message="HTTP 422: too long", status=422)
    decide = decider(transport=FakeDecider(error), retry_strategy=no_retry)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {
        "error": "DeciderError",
        "message": "HTTP 422: too long",
        "status": 422,
        "stop_reason": None,
    }


def test_the_retry_strategy_sees_the_error_and_its_status(run_ai: Any) -> None:
    seen: list[tuple[str, int | None, int]] = []

    def quick(error: Exception, attempt: int) -> RetryDecision:
        status = error.status if isinstance(error, DeciderError) else None
        seen.append((type(error).__name__, status, attempt))
        if status == 503:
            return RetryDecision.retry(Duration.from_seconds(1))
        return RetryDecision.no_retry()

    fake = FakeDecider(
        DeciderError(message="busy", status=503), answers({"answer": noul(0.9)})
    )
    decide = decider(transport=fake, retry_strategy=quick)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {"result": True}
    assert seen == [("DeciderError", 503, 1)]
    assert len(fake.requests) == 2


def test_another_error_stays_a_step_error(run_ai: Any) -> None:
    decide = decider(
        transport=FakeDecider(RuntimeError("boom")), retry_strategy=no_retry
    )

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "StepError"
    assert "boom" in value["message"]


class _CountingList(list[Any]):
    """A list that counts how often it is iterated."""

    iterations = 0

    def __iter__(self) -> Iterator[Any]:
        type(self).iterations += 1
        return super().__iter__()


def test_the_step_serializes_the_input_once(run_ai: Any) -> None:
    _CountingList.iterations = 0
    fake = FakeDecider(answers({"answer": noul(0.9)}))
    decide = decider(transport=fake)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", _CountingList([1])))

    assert value == {"result": True}
    assert fake.requests[0]["state"] == "[1]"
    assert _CountingList.iterations == 1


def test_an_input_that_is_not_json_fails_the_step(run_ai: Any) -> None:
    fake = FakeDecider()
    decide = decider(transport=fake, retry_strategy=no_retry)

    value, result = run_ai(lambda context: decide.check(context, "Q?", object()))

    assert value["error"] == "StepError"
    assert steps(result) == [("decider.check", "DeciderCheck")]
    assert fake.requests == []


def test_sends_the_arguments_as_they_are(run_ai: Any) -> None:
    fake = FakeDecider(
        answers({"answer": choice("a")}),
        answers({"answer": score(0)}),
    )
    decide = decider(transport=fake)

    value, _ = run_ai(
        lambda context: [
            decide.classify(context, "", ["a", " A "], "x"),
            decide.score(context, "Q?", [str(i) for i in range(11)], "x"),
        ]
    )

    # The model decides what it accepts. So the call does not check first.
    assert value == {"result": ["a", 0.0]}
    assert fake.requests[0]["questions"]["answer"]["instructions"] == ""
    assert len(fake.requests[1]["questions"]["answer"]["criteria"]) == 11


def test_a_transport_takes_precedence_over_an_endpoint(run_ai: Any) -> None:
    fake = FakeDecider(answers({"answer": noul(0.9)}))
    decide = decider(
        endpoint="not a url", headers={"authorization": "t"}, transport=fake
    )

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {"result": True}
    assert len(fake.requests) == 1


def test_needs_a_transport_or_an_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STRANDS_DECIDER_ENDPOINT", raising=False)
    with pytest.raises(TypeError, match="STRANDS_DECIDER_ENDPOINT"):
        decider()


@pytest.mark.parametrize(
    ("endpoint", "message"),
    [
        ("not a url", "absolute"),
        ("ftp://x.example/v1", "absolute"),
        ("/v1/systemone", "absolute"),
        ("https://user:secret@x.example/v1", "credentials"),
    ],
)
def test_refuses_an_endpoint_that_is_not_valid(endpoint: str, message: str) -> None:
    with pytest.raises(TypeError, match=message):
        decider(endpoint=endpoint)


class _Server:
    """A local ``/v1/systemone`` server that answers from a list."""

    def __init__(self) -> None:
        self.replies: list[tuple[int, dict[str, str], bytes]] = []
        self.requests: list[tuple[str, dict[str, str], Any]] = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 - the http.server name
                length = int(self.headers["content-length"])
                body = json.loads(self.rfile.read(length))
                server.requests.append(
                    (self.path, {k.lower(): v for k, v in self.headers.items()}, body)
                )
                status, headers, reply = server.replies.pop(0)
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                # A test sets a longer content-length to truncate the body.
                if "content-length" not in headers:
                    self.send_header("content-length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            def log_message(self, *args: Any) -> None:
                pass

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._http.server_port}/v1/systemone"

    def close(self) -> None:
        self._http.shutdown()
        self._http.server_close()


@pytest.fixture
def server() -> Iterator[_Server]:
    endpoint = _Server()
    yield endpoint
    endpoint.close()


def test_posts_to_the_endpoint_with_the_headers(run_ai: Any, server: _Server) -> None:
    server.replies = [(200, {}, json.dumps(answers({"answer": noul(0.9)})).encode())]
    decide = decider(endpoint=server.url, headers={"authorization": "Bearer t"})

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {"result": True}
    [(path, headers, body)] = server.requests
    assert path == "/v1/systemone"
    assert headers["authorization"] == "Bearer t"
    assert headers["content-type"] == "application/json"
    assert body["questions"]["answer"]["instructions"] == "Q?"


def test_reads_the_endpoint_from_the_environment(
    run_ai: Any, server: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STRANDS_DECIDER_ENDPOINT", server.url)
    server.replies = [(200, {}, json.dumps(answers({"answer": noul(0.1)})).encode())]
    decide = decider()

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {"result": False}
    assert len(server.requests) == 1


def test_an_http_error_raises_decider_error_with_its_status(
    run_ai: Any, server: _Server
) -> None:
    server.replies = [(422, {}, b'{"detail":"exceeds the context window"}')]
    decide = decider(endpoint=f"{server.url}?key=secret", retry_strategy=no_retry)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "DeciderError"
    assert value["status"] == 422
    assert "context window" in value["message"]
    # The checkpointed message names the endpoint without its query.
    assert "secret" not in value["message"]


def test_does_not_follow_a_redirect(run_ai: Any, server: _Server) -> None:
    server.replies = [(307, {"location": "https://other.example/v1"}, b"")]
    decide = decider(endpoint=server.url, retry_strategy=no_retry)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "DeciderError"
    assert value["status"] == 307
    assert "Redirects are not followed" in value["message"]
    assert len(server.requests) == 1


def test_a_reply_that_is_not_json_raises_decider_invalid_response_error(
    run_ai: Any, server: _Server
) -> None:
    server.replies = [(200, {}, b"<html>")]
    decide = decider(endpoint=server.url, retry_strategy=no_retry)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "DeciderInvalidResponseError"


@pytest.mark.parametrize("status", [200, 503])
def test_a_truncated_body_raises_decider_error(
    run_ai: Any, server: _Server, status: int
) -> None:
    server.replies = [(status, {"content-length": "100"}, b'{"answers"')]
    decide = decider(endpoint=server.url, retry_strategy=no_retry)

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "DeciderError"
    assert "IncompleteRead" in value["message"]
    # Headers arrived with an error status. So the error keeps it.
    assert value["status"] == (None if status == 200 else status)


def test_an_unreachable_endpoint_raises_decider_error(run_ai: Any) -> None:
    probe = ThreadingHTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
    port = probe.server_port
    probe.server_close()
    decide = decider(
        endpoint=f"http://127.0.0.1:{port}/v1/systemone?key=secret",
        retry_strategy=no_retry,
    )

    start = time.monotonic()
    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert time.monotonic() - start < WAIT_LIMIT
    assert value["error"] == "DeciderError"
    assert value["status"] is None
    assert "could not be reached" in value["message"]
    assert "secret" not in value["message"]


@pytest.mark.parametrize("probability", [1.5, -0.5, 7, -3])
def test_a_probability_outside_zero_to_one_is_an_invalid_reply(
    run_ai: Any, probability: float
) -> None:
    decide = decider(
        transport=FakeDecider(
            answers({"answer": noul(probability)}),
            answers({"o0": noul(0.9), "o1": noul(probability)}),
        ),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(
        lambda context: [
            _error_name(lambda: decide.check(context, "Q?", "x")),
            _error_name(lambda: decide.label(context, "Q?", ["a", "b"], "x")),
        ]
    )

    assert value == {
        "result": ["DeciderInvalidResponseError", "DeciderInvalidResponseError"]
    }


@pytest.mark.parametrize(("probability", "expected"), [(1.005, True), (-0.005, False)])
def test_a_probability_within_rounding_of_the_range_is_clamped(
    run_ai: Any, probability: float, expected: bool
) -> None:
    decide = decider(transport=FakeDecider(answers({"answer": noul(probability)})))

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value == {"result": expected}


def test_a_replay_returns_the_checkpointed_answer_without_calling_the_model(
    run_ai: Any,
) -> None:
    fake = FakeDecider(answers({"answer": noul(0.9)}))
    decide = decider(transport=fake)

    def body(context: Any) -> Any:
        answer = decide.check(context, "Q?", "x")
        # The wait ends the invocation. The next one replays the step.
        context.wait(Duration.from_seconds(1))
        return answer

    value, _ = run_ai(body)

    assert value == {"result": True}
    assert len(fake.requests) == 1


def _error_name(call: Any) -> str:
    try:
        call()
    except Exception as error:  # noqa: BLE001 - the test inspects it
        return type(error).__name__
    return "ok"


def test_the_handler_default_retry_strategy_applies_when_none_is_set() -> None:
    """The decider step has no strategy of its own, so the handler's applies."""
    from aws_durable_execution_sdk_python import DurableContext, durable_execution
    from aws_durable_execution_sdk_python_testing.runner import (
        DurableFunctionTestRunner,
    )

    fake = FakeDecider(DeciderError(message="busy", status=503))
    decide = decider(transport=fake)

    @durable_execution(default_retry_strategy=no_retry)
    def handler(_event: Any, context: DurableContext) -> Any:
        try:
            decide.check(context, "Q?", "x")
        except DeciderError as error:
            return {"error": error.message}
        return {"error": None}

    with DurableFunctionTestRunner(handler=handler, poll_interval=0.05) as runner:
        result = runner.run(input="{}", execution_timeout=WAIT_LIMIT)

    assert json.loads(result.result) == {"error": "busy"}
    # The SDK default would retry a 503. The handler default does not.
    assert len(fake.requests) == 1


# ---------------------------------------------------------------------------
# fallback_transport


def test_fallback_uses_the_primary_when_the_top_score_is_high(run_ai: Any) -> None:
    primary = FakeDecider(
        answers({"answer": choice("billing", {"billing": 0.9, "sales": 0.1})})
    )
    fallback = FakeDecider(
        answers({"answer": choice("sales", {"billing": 0.1, "sales": 0.9})})
    )
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, result = run_ai(
        lambda context: decide.classify(
            context, "Which team?", ["billing", "sales"], "x"
        )
    )

    assert value == {"result": "billing"}
    assert len(primary.requests) == 1
    assert fallback.requests == []
    assert steps(result) == [("decider.classify", "DeciderClassify")]


def test_fallback_keeps_the_primary_when_the_score_equals_min_score(
    run_ai: Any,
) -> None:
    primary = FakeDecider(answers({"answer": choice("a", {"a": 0.8, "b": 0.2})}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value == {"result": "a"}
    assert fallback.requests == []


def test_fallback_calls_the_fallback_with_the_same_request(run_ai: Any) -> None:
    primary = FakeDecider(
        answers({"answer": choice("billing", {"billing": 0.4, "sales": 0.6})})
    )
    # The fallback answer is used even though its own top score is below
    # min_score.
    fallback = FakeDecider(
        answers({"answer": choice("sales", {"billing": 0.6, "sales": 0.4})})
    )
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(
        lambda context: decide.classify(
            context, "Which team?", ["billing", "sales"], "x"
        )
    )

    assert value == {"result": "sales"}
    assert len(primary.requests) == 1
    assert fallback.requests == primary.requests


def test_fallback_check_uses_the_top_of_yes_and_no(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": noul(0.4)}))
    fallback = FakeDecider(answers({"answer": noul(0.95)}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(lambda context: decide.check(context, "Urgent?", "x"))

    # 0.4 for yes means 0.6 for no. The top option score is 0.6.
    assert value == {"result": True}
    assert len(primary.requests) == 1
    assert len(fallback.requests) == 1


def test_fallback_check_keeps_a_confident_no_on_the_primary(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": noul(0.1)}))
    fallback = FakeDecider(answers({"answer": noul(0.95)}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(lambda context: decide.check(context, "Urgent?", "x"))

    assert value == {"result": False}
    assert fallback.requests == []


def test_fallback_score_uses_the_top_level_probability_not_confidence(
    run_ai: Any,
) -> None:
    primary = FakeDecider(
        answers(
            {
                "answer": {
                    **score(0, {"0": 0.1, "1": 0.9}),
                    "confidence": 0.0,
                }
            }
        )
    )
    fallback = FakeDecider(answers({"answer": score(1, {"0": 0.9, "1": 0.1})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(
        lambda context: decide.score(context, "How angry?", ["calm", "mad"], "x")
    )

    # The score field is 0, but the top level probability is 0.9. So the
    # primary stays, and confidence 0.0 does not call the fallback.
    assert value == {"result": 0.0}
    assert fallback.requests == []


def test_fallback_score_uses_the_fallback_when_the_top_level_is_low(
    run_ai: Any,
) -> None:
    primary = FakeDecider(answers({"answer": score(1, {"0": 0.7, "1": 0.3})}))
    fallback = FakeDecider(answers({"answer": score(1, {"0": 0.1, "1": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(
        lambda context: decide.score(context, "How angry?", ["calm", "mad"], "x")
    )

    assert value == {"result": 1.0}
    assert len(fallback.requests) == 1


def test_fallback_label_uses_the_lowest_answer_score(run_ai: Any) -> None:
    # The top scores are 1.0 and 0.79. Their mean is above min_score.
    primary = FakeDecider(answers({"o0": noul(1.0), "o1": noul(0.79)}))
    fallback = FakeDecider(answers({"o0": noul(0.9), "o1": noul(0.1)}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(
        lambda context: decide.label(context, "Which topics?", ["a", "b"], "x")
    )

    assert value == {"result": ["a"]}
    assert len(primary.requests) == 1
    assert len(fallback.requests) == 1


def test_fallback_keeps_the_primary_when_every_label_is_confident(
    run_ai: Any,
) -> None:
    primary = FakeDecider(answers({"o0": noul(0.95), "o1": noul(0.05)}))
    fallback = FakeDecider(answers({"o0": noul(0.9), "o1": noul(0.1)}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    value, _ = run_ai(
        lambda context: decide.label(context, "Which topics?", ["a", "b"], "x")
    )

    assert value == {"result": ["a"]}
    assert fallback.requests == []


def test_fallback_reads_a_partial_probability_map(run_ai: Any) -> None:
    # Missing option keys are not checked. The one score is valid.
    primary = FakeDecider(answers({"answer": choice("a", {"a": 0.9})}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.95)
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value == {"result": "b"}
    assert len(fallback.requests) == 1


def test_fallback_keeps_the_primary_for_empty_probabilities(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": choice("a")}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.95)
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value == {"result": "a"}
    assert fallback.requests == []


@pytest.mark.parametrize(
    "probabilities",
    [
        {"a": 0.9, "b": "high"},
        {"a": 0.9, "b": False},
        {"a": 0.9, "b": float("nan")},
        {"a": 0.9, "b": float("inf")},
        {"a": 0.9, "b": 10**1000},
    ],
)
def test_fallback_keeps_the_primary_for_an_invalid_probability(
    run_ai: Any, probabilities: dict[str, Any]
) -> None:
    primary = FakeDecider(answers({"answer": choice("a", probabilities)}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.95)
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value == {"result": "a"}
    assert fallback.requests == []


def test_fallback_uses_a_finite_score_outside_zero_to_one(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": choice("a", {"a": -0.5, "b": -0.25})}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.0)
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    # The top score is -0.25. Clamping the values to 0 or rejecting them
    # would keep the primary.
    assert value == {"result": "b"}
    assert len(fallback.requests) == 1


def test_fallback_keeps_the_primary_when_noul_is_missing(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": {"type": "noul"}}))
    fallback = FakeDecider(answers({"answer": noul(0.95)}))
    decide = decider(
        transport=fallback_transport(
            primary=primary, fallback=fallback, min_score=0.95
        ),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_huge_noul_is_an_invalid_reply_not_a_fallback(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": noul(10**1000)}))
    fallback = FakeDecider(answers({"answer": noul(0.95)}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.check(context, "Q?", "x"))

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_huge_score_position_is_an_invalid_reply_not_a_fallback(
    run_ai: Any,
) -> None:
    primary = FakeDecider(answers({"answer": score(10**1000, {"0": 0.9})}))
    fallback = FakeDecider(answers({"answer": score(1, {"0": 0.1, "1": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(
        lambda context: decide.score(context, "How angry?", ["calm", "mad"], "x")
    )

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_keeps_the_primary_when_a_label_answer_is_missing(
    run_ai: Any,
) -> None:
    # o0 is low. Only the missing o1 keeps the reply with the primary.
    primary = FakeDecider(answers({"o0": noul(0.4)}))
    fallback = FakeDecider(answers({"o0": noul(0.9), "o1": noul(0.1)}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.label(context, "Q?", ["a", "b"], "x"))

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_does_not_hide_a_choice_without_a_choice_field(
    run_ai: Any,
) -> None:
    primary = FakeDecider(
        answers({"answer": {"type": "choice", "probabilities": {"a": 0.2, "b": 0.7}}})
    )
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_does_not_hide_a_choice_outside_the_options(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": choice("other", {"a": 0.2, "b": 0.7})}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_does_not_hide_a_score_without_a_score_field(run_ai: Any) -> None:
    primary = FakeDecider(
        answers({"answer": {"type": "score", "probabilities": {"0": 0.2, "1": 0.7}}})
    )
    fallback = FakeDecider(answers({"answer": score(1, {"0": 0.1, "1": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(
        lambda context: decide.score(context, "How angry?", ["calm", "mad"], "x")
    )

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_does_not_hide_a_score_outside_the_scale(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": score(2, {"0": 0.2, "1": 0.7})}))
    fallback = FakeDecider(answers({"answer": score(1, {"0": 0.1, "1": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(
        lambda context: decide.score(context, "How angry?", ["calm", "mad"], "x")
    )

    assert value["error"] == "DeciderInvalidResponseError"
    assert fallback.requests == []


def test_fallback_primary_error_surfaces_unchanged(run_ai: Any) -> None:
    primary = FakeDecider(DeciderError(message="primary failed", status=503))
    fallback = FakeDecider(answers({"answer": choice("a", {"a": 1.0})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value["error"] == "DeciderError"
    assert value["message"] == "primary failed"
    assert value["status"] == 503
    assert fallback.requests == []


def test_fallback_error_surfaces_unchanged(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": choice("a", {"a": 0.2, "b": 0.7})}))
    fallback = FakeDecider(DeciderError(message="fallback failed", status=422))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value["error"] == "DeciderError"
    assert value["message"] == "fallback failed"
    assert value["status"] == 422
    assert len(primary.requests) == 1
    assert len(fallback.requests) == 1


def test_an_invalid_fallback_reply_is_not_retried_by_the_fallback(
    run_ai: Any,
) -> None:
    primary = FakeDecider(answers({"answer": choice("a", {"a": 0.2, "b": 0.7})}))
    fallback = FakeDecider(answers({"answer": {"type": "choice", "probabilities": {}}}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8),
        retry_strategy=no_retry,
    )

    value, _ = run_ai(lambda context: decide.classify(context, "Q?", ["a", "b"], "x"))

    assert value["error"] == "DeciderInvalidResponseError"
    assert len(fallback.requests) == 1


def test_fallback_replay_calls_each_transport_once(run_ai: Any) -> None:
    primary = FakeDecider(answers({"answer": choice("a", {"a": 0.2, "b": 0.7})}))
    fallback = FakeDecider(answers({"answer": choice("b", {"a": 0.1, "b": 0.9})}))
    decide = decider(
        transport=fallback_transport(primary=primary, fallback=fallback, min_score=0.8)
    )

    def body(context: Any) -> Any:
        answer = decide.classify(context, "Q?", ["a", "b"], "x")
        # The wait ends the invocation. The next one replays the step.
        context.wait(Duration.from_seconds(1))
        return answer

    value, _ = run_ai(body)

    assert value == {"result": "b"}
    assert len(primary.requests) == 1
    assert len(fallback.requests) == 1
