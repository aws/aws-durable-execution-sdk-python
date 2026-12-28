# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Tests for the inline decider transport, against the shared tiny fixture."""

from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest


np = pytest.importorskip("numpy")
pytest.importorskip("onnxruntime")
pytest.importorskip("tokenizers")

from aws_durable_execution_sdk_python_extensions.ai import (  # noqa: E402
    DeciderError,
    decider,
    inline_transport,
)
from aws_durable_execution_sdk_python_extensions.ai import (  # noqa: E402
    inline as inline_module,
)


FIXTURE = Path(__file__).with_name("inline_fixture")
MODEL_DIR = FIXTURE / "model"
ROWS = [
    json.loads(line) for line in (FIXTURE / "vectors.jsonl").read_text().splitlines()
]
SUCCESS_ROWS = [row for row in ROWS if "error" not in row]
ERROR_ROWS = [row for row in ROWS if "error" in row]
REQUEST: Any = {
    "model": "tiny-pointer",
    "state": "Customer: my order arrived nine days late and the box was damaged.",
    "questions": {
        "answer": {"type": "noul", "instructions": "The customer wants a refund."}
    },
}


def row_id(row: dict[str, Any]) -> str:
    return str(row["case"])


@pytest.fixture(scope="module")
def transport() -> Any:
    return inline_transport(MODEL_DIR)


def encoded(row: dict[str, Any], question_name: str) -> Any:
    runtime = inline_module._runtime_for(str(MODEL_DIR), None)
    expected = row["expected"]["questions"][question_name]
    question = row["request"]["questions"][question_name]
    rendered = inline_module._render_question(question)
    state_encoding = runtime.tokenizer.encode(
        expected["state_text"], add_special_tokens=True
    )
    question_encoding = runtime.tokenizer.encode(
        rendered.text, add_special_tokens=False
    )
    return runtime, expected, rendered, state_encoding, question_encoding


@pytest.mark.parametrize("row", SUCCESS_ROWS, ids=row_id)
def test_fixture_answers_match_exactly(transport: Any, row: dict[str, Any]) -> None:
    reply = transport(row["request"])
    expected = row["expected"]["answers"]

    assert set(reply) == {"answers"}
    assert set(reply["answers"]) == set(expected)
    for name, answer in reply["answers"].items():
        assert set(answer) == set(expected[name])
    assert reply == {"answers": expected}


@pytest.mark.parametrize("row", SUCCESS_ROWS, ids=row_id)
def test_fixture_prompt_tokens_and_option_indices_match(
    row: dict[str, Any],
) -> None:
    for question_name in row["expected"]["questions"]:
        _, expected, rendered, state_encoding, question_encoding = encoded(
            row, question_name
        )

        assert rendered.kind == expected["kind"]
        assert rendered.text == expected["question_text"]
        assert list(rendered.slot_labels) == expected["slot_labels"]
        assert list(rendered.slot_descriptions) == expected["slot_descriptions"]
        assert [list(span) for span in rendered.option_spans] == expected[
            "option_spans"
        ]
        assert rendered.n_slots == expected["n_slots"]

        assert state_encoding.ids == expected["state_token_ids"]
        assert question_encoding.ids == expected["question_token_ids"]
        assert state_encoding.ids + question_encoding.ids == expected["token_ids"]
        assert [list(offset) for offset in state_encoding.offsets] == expected[
            "state_offsets"
        ]
        assert [list(offset) for offset in question_encoding.offsets] == expected[
            "question_offsets"
        ]
        assert len(state_encoding.ids) == expected["state_token_count"]

        opt_idx = inline_module._option_token_index(
            question_encoding.offsets, list(rendered.option_spans)
        )
        assert opt_idx == expected["opt_idx"]
        positions = [len(state_encoding.ids) + index for index in opt_idx]
        assert positions == expected["positions"]


@pytest.mark.parametrize("row", SUCCESS_ROWS, ids=row_id)
def test_fixture_logits_and_probabilities_match(row: dict[str, Any]) -> None:
    for question_name in row["expected"]["questions"]:
        runtime, expected, rendered, state_encoding, question_encoding = encoded(
            row, question_name
        )
        opt_idx = inline_module._option_token_index(
            question_encoding.offsets, list(rendered.option_spans)
        )
        positions = [len(state_encoding.ids) + index for index in opt_idx]
        token_ids = [*state_encoding.ids, *question_encoding.ids]
        feeds = {
            "input_ids": np.array([token_ids], dtype=np.int64),
            "attention_mask": np.ones((1, len(token_ids)), dtype=np.int64),
            "n_slots": np.array([rendered.n_slots], dtype=np.int64),
            "opt_idx": np.array([positions], dtype=np.int64),
        }

        logits = runtime.session.run(["logits"], feeds)[0][0]
        assert len(logits) == len(expected["logits"])
        assert all(
            abs(actual - wanted) <= 0.00001
            for actual, wanted in zip(logits, expected["logits"], strict=True)
        )

        temperature = float(
            runtime.temperature_by_kind.get(rendered.kind, runtime.temperature)
        )
        values = np.asarray(logits[: rendered.n_slots], dtype=np.float64) / max(
            temperature, 1e-6
        )
        values = values - values.max()
        exponentials = np.exp(values)
        probabilities = (exponentials / exponentials.sum()).tolist()
        assert len(probabilities) == len(expected["probabilities"])
        assert all(
            abs(actual - wanted) <= 0.00001
            for actual, wanted in zip(
                probabilities, expected["probabilities"], strict=True
            )
        )


@pytest.mark.parametrize("row", ERROR_ROWS, ids=row_id)
def test_fixture_errors_match(row: dict[str, Any]) -> None:
    runtime = inline_module._runtime_for(str(MODEL_DIR), None)
    state_text = inline_module._render_state(row["request"]["state"])
    question = next(iter(row["request"]["questions"].values()))
    rendered = inline_module._render_question(question)
    state_encoding = runtime.tokenizer.encode(state_text, add_special_tokens=True)
    question_encoding = runtime.tokenizer.encode(
        rendered.text, add_special_tokens=False
    )
    assert len(state_encoding.ids) == row["expected"]["state_token_count"]
    assert len(question_encoding.ids) == row["expected"]["question_token_count"]

    transport = inline_transport(MODEL_DIR)
    with pytest.raises(DeciderError) as caught:
        transport(row["request"])

    assert caught.value.status == row["error"]["status"] == 422
    assert str(caught.value) == row["error"]["message"]
    assert not hasattr(caught.value, "reason")


def test_label_runs_all_questions_in_one_step(run_ai: Any) -> None:
    decide = decider(transport=inline_transport(MODEL_DIR), threshold=0.47)
    labels = ["refund", "billing", "technical", "shipping"]
    state = "The customer was charged twice and wants the second charge returned."

    value, result = run_ai(
        lambda context: decide.label(context, "Which labels apply?", labels, state)
    )

    assert value == {"result": labels}
    assert [
        (operation.name, operation.sub_type) for operation in result.operations
    ] == [("decider.label", "DeciderLabel")]


def test_multi_question_request_encodes_state_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = inline_module._runtime_for(str(MODEL_DIR), None)
    tokenizer = Mock(wraps=runtime.tokenizer)
    monkeypatch.setattr(
        inline_module, "_runtime_for", lambda *_: replace(runtime, tokenizer=tokenizer)
    )
    transport = inline_transport(MODEL_DIR)
    request: Any = {
        **REQUEST,
        "questions": {
            "first": REQUEST["questions"]["answer"],
            "second": {"type": "noul", "instructions": "The order arrived late."},
        },
    }
    for state in ("Order arrived late.", "The package arrived on time."):
        request["state"] = state
        tokenizer.reset_mock()
        reply = transport(request)
        assert set(reply["answers"]) == {"first", "second"}
        state_calls = [
            call
            for call in tokenizer.encode.call_args_list
            if call.kwargs.get("add_special_tokens") is True
        ]
        assert len(state_calls) == 1
        assert state_calls[0].args == (inline_module._render_state(state),)

    tokenizer.reset_mock()
    request["questions"] = {}
    assert transport(request) == {"answers": {}}
    tokenizer.encode.assert_not_called()


def test_one_runtime_is_cached_per_model_dir_and_onnx_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loads: list[tuple[str, str]] = []
    real_load = inline_module._load_runtime

    def counting_load(model_dir: str, settings: Any) -> Any:
        loads.append((model_dir, settings.onnx_file))
        return real_load(model_dir, settings)

    monkeypatch.setattr(inline_module, "_load_runtime", counting_load)
    inline_module._clear_inline_cache()
    try:
        first = inline_transport(MODEL_DIR)
        second = inline_transport(MODEL_DIR)
        explicit = inline_transport(MODEL_DIR, onnx_file="pointer-fp32.onnx")

        assert first(REQUEST) == second(REQUEST) == explicit(REQUEST)
        assert loads == [(str(MODEL_DIR), "pointer-fp32.onnx")]
    finally:
        inline_module._clear_inline_cache()


def test_symlink_model_dir_shares_one_runtime_per_onnx_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    model_dir = tmp_path / "model"
    model_dir.mkdir()
    for name in (
        "strands_decider_config.json",
        "calibration.json",
        "tokenizer.json",
        "pointer-fp32.onnx",
    ):
        (model_dir / name).symlink_to(MODEL_DIR / name)
    (model_dir / "other.onnx").symlink_to(MODEL_DIR / "pointer-fp32.onnx")
    alias = tmp_path / "model-alias"
    alias.symlink_to(model_dir, target_is_directory=True)

    loads: list[tuple[str, str]] = []
    real_load = inline_module._load_runtime

    def counting_load(model_dir: str, settings: Any) -> Any:
        loads.append((model_dir, settings.onnx_file))
        return real_load(model_dir, settings)

    monkeypatch.setattr(inline_module, "_load_runtime", counting_load)
    inline_module._clear_inline_cache()
    try:
        real_transport = inline_transport(model_dir)
        alias_transport = inline_transport(alias)

        assert real_transport(REQUEST) == alias_transport(REQUEST)
        canonical = os.path.realpath(model_dir)
        assert loads == [(canonical, "pointer-fp32.onnx")]

        inline_module._runtime_for(str(model_dir), "other.onnx")

        assert loads == [
            (canonical, "pointer-fp32.onnx"),
            (canonical, "other.onnx"),
        ]
        assert len(inline_module._RUNTIMES) == 2
    finally:
        inline_module._clear_inline_cache()


def test_concurrent_first_calls_share_one_initialization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loads = 0
    lock = threading.Lock()
    real_load = inline_module._load_runtime

    def slow_load(model_dir: str, settings: Any) -> Any:
        nonlocal loads
        with lock:
            loads += 1
        time.sleep(0.05)
        return real_load(model_dir, settings)

    monkeypatch.setattr(inline_module, "_load_runtime", slow_load)
    inline_module._clear_inline_cache()
    try:
        transports = [inline_transport(MODEL_DIR) for _ in range(8)]
        barrier = threading.Barrier(len(transports))

        def call(transport: Any) -> Any:
            barrier.wait()
            return transport(REQUEST)

        with ThreadPoolExecutor(max_workers=len(transports)) as pool:
            replies = list(pool.map(call, transports))

        assert loads == 1
        assert all(reply == replies[0] for reply in replies)
    finally:
        inline_module._clear_inline_cache()


def test_calibration_values_take_precedence(tmp_path: Path) -> None:
    (tmp_path / "strands_decider_config.json").write_text(
        json.dumps(
            {
                "contract_version": "1.0.0",
                "head_type": "pointer",
                "onnx_file": "pointer-fp32.onnx",
                "max_length": 100,
                "ordinal_smoothing": 0.25,
            }
        )
    )
    (tmp_path / "calibration.json").write_text(
        json.dumps({"max_length": 200, "ordinal_smoothing": 0.5})
    )

    settings = inline_module._settings(str(tmp_path), None)

    assert settings.max_length == 200
    assert settings.ordinal_smoothing == 0.5


def test_config_values_are_the_fallback(tmp_path: Path) -> None:
    (tmp_path / "strands_decider_config.json").write_text(
        json.dumps(
            {
                "contract_version": "1.0.0",
                "head_type": "pointer",
                "onnx_file": "pointer-fp32.onnx",
                "max_length": 100,
                "ordinal_smoothing": 0.25,
            }
        )
    )
    (tmp_path / "calibration.json").write_text("{}")

    settings = inline_module._settings(str(tmp_path), None)

    assert settings.max_length == 100
    assert settings.ordinal_smoothing == 0.25


def test_noul_criteria_replace_individual_defaults() -> None:
    rendered = inline_module._render_question(
        {
            "type": "noul",
            "instructions": "Is it true?",
            "criteria": {"true": "yes, it holds"},
        }
    )

    assert rendered.slot_descriptions == (
        "the statement does not hold for this state",
        "yes, it holds",
    )
