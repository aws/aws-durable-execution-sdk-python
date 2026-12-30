# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""An in-process transport for a Strands Decider pointer-head model.

This module is experimental. Its API can change in any release.

:func:`inline_transport` loads a model folder with ``onnxruntime`` and
``tokenizers``. The model runs in the durable function's process. There is no
network call, and the function's role needs no permission for the model. The
model files are not downloaded: the caller supplies the folder.

The transport reads the prompt protocol, ONNX filename, token window, and
calibration from the folder. It does not know a model family. It supports the
pointer-head protocol with ``contract_version`` ``1.0.0``.
"""

from __future__ import annotations

import importlib
import json
import math
import os
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from aws_durable_execution_sdk_python_extensions.ai.errors import (
    AiError,
    DeciderError,
)
from aws_durable_execution_sdk_python_extensions.ai.transports import (
    DeciderRequest,
    DeciderTransport,
)


_CONTRACT_VERSION = "1.0.0"
_HEAD_TYPE = "pointer"
_CONFIG_FILE = "strands_decider_config.json"
_CALIBRATION_FILE = "calibration.json"
_TOKENIZER_FILE = "tokenizer.json"
_NOUL_SLOT_LABELS = ("false", "true")
_NOUL_DEFAULT_CRITERIA = {
    "false": "the statement does not hold for this state",
    "true": "the statement holds for this state",
}


@dataclass(frozen=True)
class _Runtime:
    """One tokenizer and ONNX session, shared by every caller in the process."""

    numpy: Any
    tokenizer: Any
    session: Any
    max_length: int
    temperature: float
    temperature_by_kind: Mapping[str, float]
    ordinal_smoothing: float


@dataclass(frozen=True)
class _Settings:
    """The model-specific values that the folder supplies."""

    onnx_file: str
    max_length: int
    temperature: float
    temperature_by_kind: Mapping[str, float]
    ordinal_smoothing: float


@dataclass(frozen=True)
class _Question:
    kind: str
    text: str
    slot_labels: tuple[str, ...]
    slot_descriptions: tuple[str, ...]
    option_spans: tuple[tuple[int, int], ...]
    n_slots: int


_RUNTIMES: dict[tuple[str, str], _Runtime] = {}
_RUNTIMES_LOCK = threading.Lock()


def _clear_inline_cache() -> None:
    """Drop every cached tokenizer and session. Tests use this."""
    with _RUNTIMES_LOCK:
        _RUNTIMES.clear()


def _read_json(path: str) -> Any:
    with open(path, encoding="utf-8") as file:
        return json.load(file)


def _settings(model_dir: str, onnx_file: str | None) -> _Settings:
    config_path = os.path.join(model_dir, _CONFIG_FILE)
    config = _read_json(config_path)
    contract_version = config.get("contract_version")
    if contract_version != _CONTRACT_VERSION:
        raise AiError(
            message=(
                f"inline_transport() supports contract_version "
                f'"{_CONTRACT_VERSION}", but {config_path} has '
                f"{contract_version!r}."
            )
        )
    head_type = config.get("head_type")
    if head_type != _HEAD_TYPE:
        raise AiError(
            message=(
                f'inline_transport() supports head_type "{_HEAD_TYPE}", but '
                f"{config_path} has {head_type!r}."
            )
        )
    configured_onnx = config.get("onnx_file")
    selected_onnx = onnx_file if onnx_file is not None else configured_onnx
    if not isinstance(selected_onnx, str) or not selected_onnx:
        raise AiError(message=f"{config_path} does not name an ONNX file.")

    calibration_path = os.path.join(model_dir, _CALIBRATION_FILE)
    calibration = _read_json(calibration_path)
    max_length = calibration.get("max_length", config.get("max_length", 4096))
    ordinal_smoothing = calibration.get(
        "ordinal_smoothing", config.get("ordinal_smoothing", 0.0)
    )
    return _Settings(
        onnx_file=selected_onnx,
        max_length=int(max_length),
        temperature=float(calibration.get("temperature", 1.0)),
        temperature_by_kind=calibration.get("temperature_by_kind") or {},
        ordinal_smoothing=float(ordinal_smoothing),
    )


def _load_package(name: str) -> Any:
    """Import an optional runtime package, or raise the existing AiError style."""
    try:
        return importlib.import_module(name)
    except ImportError as error:
        missing = getattr(error, "name", None)
        if missing == name or (
            isinstance(missing, str) and missing.startswith(f"{name}.")
        ):
            message = (
                f"inline_transport() needs the {name} package. "
                "Install it next to this package."
            )
        else:
            message = (
                f"inline_transport() could not load the {name} package. See the cause."
            )
        raise AiError(message=message) from error


def _load_runtime(model_dir: str, settings: _Settings) -> _Runtime:
    numpy = _load_package("numpy")
    ort = _load_package("onnxruntime")
    tokenizers = _load_package("tokenizers")

    tokenizer = tokenizers.Tokenizer.from_file(os.path.join(model_dir, _TOKENIZER_FILE))
    # Set these once. They are shared tokenizer state, not per-request options.
    tokenizer.no_padding()
    tokenizer.no_truncation()

    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    session = ort.InferenceSession(
        os.path.join(model_dir, settings.onnx_file),
        sess_options=options,
        providers=["CPUExecutionProvider"],
    )
    return _Runtime(
        numpy=numpy,
        tokenizer=tokenizer,
        session=session,
        max_length=settings.max_length,
        temperature=settings.temperature,
        temperature_by_kind=settings.temperature_by_kind,
        ordinal_smoothing=settings.ordinal_smoothing,
    )


def _runtime_for(model_dir: str, onnx_file: str | None) -> _Runtime:
    # A symlink and its target are one model folder, so they share one runtime.
    model_dir = os.path.realpath(model_dir)
    settings = _settings(model_dir, onnx_file)
    key = (model_dir, settings.onnx_file)
    with _RUNTIMES_LOCK:
        runtime = _RUNTIMES.get(key)
        if runtime is None:
            runtime = _load_runtime(model_dir, settings)
            _RUNTIMES[key] = runtime
        return runtime


def _render_content(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content.strip()
    return json.dumps(content, indent=2, ensure_ascii=False, sort_keys=False)


def _render_state(state: Any) -> str:
    return f"<state>\n{_render_content(state)}\n</state>\n"


def _option_block(
    pairs: Sequence[tuple[str, str]],
) -> tuple[str, tuple[str, ...], tuple[tuple[int, int], ...]]:
    lines: list[str] = []
    descriptions: list[str] = []
    spans: list[tuple[int, int]] = []
    cursor = 0
    for index, (name, description) in enumerate(pairs):
        collapsed = " ".join((description or "").split())
        descriptions.append(collapsed)
        line = f"{index + 1}. {name}"
        if collapsed:
            line += f" — {collapsed}"
        lines.append(line)
        spans.append((cursor, cursor + len(line)))
        cursor += len(line) + 1
    return "\n".join(lines), tuple(descriptions), tuple(spans)


def _render_question(question: Mapping[str, Any]) -> _Question:
    instructions = _render_content(question.get("instructions"))
    kind = question["type"]
    if kind == "noul":
        criteria = {**_NOUL_DEFAULT_CRITERIA, **(question.get("criteria") or {})}
        pairs = [
            (label, _render_content(criteria[label])) for label in _NOUL_SLOT_LABELS
        ]
        header = "Decide whether the statement is true of the state."
    elif kind == "choice":
        pairs = [
            (name, _render_content(description))
            for name, description in (question.get("criteria") or {}).items()
        ]
        header = "Select exactly one option."
    elif kind == "score":
        pairs = [
            (str(index), _render_content(description))
            for index, description in enumerate(question.get("criteria") or [])
        ]
        header = "Rate the state against the ordered levels below (lowest first)."
    else:
        raise ValueError(f"unknown question type {kind!r}")

    block, descriptions, block_spans = _option_block(pairs)
    prefix = f'<question type="{kind}">\n{header}\n{instructions}\n<options>\n'
    text = prefix + block + "\n</options>\n</question>\n<answer>"
    base = len(prefix)
    return _Question(
        kind=kind,
        text=text,
        slot_labels=tuple(name for name, _ in pairs),
        slot_descriptions=descriptions,
        option_spans=tuple((base + start, base + end) for start, end in block_spans),
        n_slots=len(pairs),
    )


def _option_token_index(
    offsets: Sequence[tuple[int, int]], spans: Sequence[tuple[int, int]]
) -> list[int]:
    indices: list[int] = []
    for start, end in spans:
        last = -1
        for index, (low, high) in enumerate(offsets):
            if high <= low:
                continue
            if low >= start and high <= end:
                last = index
        if last < 0:
            raise DeciderError(
                message=(
                    f"option span ({start},{end}) has no tokens left; the prompt "
                    "was truncated through its option list"
                ),
                status=422,
            )
        indices.append(last)
    return indices


def _choice_confidence(probabilities: Sequence[float]) -> float:
    count = len(probabilities)
    if count <= 1:
        return 1.0
    value = (count * max(probabilities) - 1.0) / (count - 1.0)
    return float(max(0.0, min(1.0, value)))


def _score_confidence(
    probabilities: Sequence[float], *, ordinal_smoothing: float
) -> float:
    count = len(probabilities)
    if count <= 1:
        return 1.0
    total = sum(probabilities)
    if total <= 0:
        return 0.0
    normalized = [value / total for value in probabilities]
    mean = sum(index * value for index, value in enumerate(normalized))
    variance = sum(
        value * (index - mean) ** 2 for index, value in enumerate(normalized)
    )
    sigma = math.sqrt(variance)
    sigma_max = (count - 1) / 2.0
    sigma_floor = math.sqrt(ordinal_smoothing) if ordinal_smoothing > 0 else 0.0
    if sigma_max <= sigma_floor:
        return 1.0 if sigma <= sigma_floor else 0.0
    confidence = (sigma_max - sigma) / (sigma_max - sigma_floor)
    return float(max(0.0, min(1.0, confidence)))


def _decode(
    question: _Question,
    probabilities: Sequence[float],
    *,
    ordinal_smoothing: float,
) -> dict[str, Any]:
    if question.kind == "noul":
        index = question.slot_labels.index("true")
        return {"type": "noul", "noul": round(float(probabilities[index]), 4)}

    if question.kind == "choice":
        by_name = {
            name: float(probability)
            for name, probability in zip(
                question.slot_labels, probabilities, strict=True
            )
        }
        best = max(by_name, key=lambda name: by_name[name])
        return {
            "type": "choice",
            "choice": best,
            "probabilities": {name: round(value, 4) for name, value in by_name.items()},
            "confidence": round(_choice_confidence(list(by_name.values())), 4),
        }

    by_level = {
        name: float(probability)
        for name, probability in zip(question.slot_labels, probabilities, strict=True)
    }
    expected = sum(int(level) * probability for level, probability in by_level.items())
    ordered = {str(index): by_level[str(index)] for index in range(len(by_level))}
    legend = {
        level: description
        for level, description in sorted(
            zip(
                question.slot_labels,
                question.slot_descriptions,
                strict=True,
            ),
            key=lambda pair: int(pair[0]),
        )
    }
    return {
        "type": "score",
        "score": round(float(expected), 4),
        "legend": legend,
        "probabilities": {level: round(value, 4) for level, value in ordered.items()},
        "confidence": round(
            _score_confidence(
                list(ordered.values()), ordinal_smoothing=ordinal_smoothing
            ),
            4,
        ),
    }


def _run_question(
    runtime: _Runtime, state_ids: Sequence[int], question: Mapping[str, Any]
) -> Any:
    rendered = _render_question(question)
    question_encoding = runtime.tokenizer.encode(
        rendered.text, add_special_tokens=False
    )
    state_count = len(state_ids)
    question_count = len(question_encoding.ids)
    total = state_count + question_count
    if total > runtime.max_length:
        raise DeciderError(
            message=(
                f"prompt of {total} tokens ({state_count} state + "
                f"{question_count} question) exceeds the context window of "
                f"{runtime.max_length} tokens"
            ),
            status=422,
        )

    opt_idx = _option_token_index(
        question_encoding.offsets, list(rendered.option_spans)
    )
    positions = [state_count + index for index in opt_idx]
    token_ids = [*state_ids, *question_encoding.ids]
    numpy = runtime.numpy
    feeds = {
        "input_ids": numpy.array([token_ids], dtype=numpy.int64),
        "attention_mask": numpy.ones((1, len(token_ids)), dtype=numpy.int64),
        "n_slots": numpy.array([rendered.n_slots], dtype=numpy.int64),
        "opt_idx": numpy.array([positions], dtype=numpy.int64),
    }
    logits = runtime.session.run(["logits"], feeds)[0][0]
    temperature = float(
        runtime.temperature_by_kind.get(rendered.kind, runtime.temperature)
    )
    values = numpy.asarray(logits[: rendered.n_slots], dtype=numpy.float64) / max(
        temperature, 1e-6
    )
    values = values - values.max()
    exponentials = numpy.exp(values)
    probabilities = (exponentials / exponentials.sum()).tolist()
    return _decode(
        rendered,
        probabilities,
        ordinal_smoothing=runtime.ordinal_smoothing,
    )


def _answer_request(runtime: _Runtime, request: DeciderRequest) -> dict[str, Any]:
    if not request["questions"]:
        return {"answers": {}}
    state_ids = runtime.tokenizer.encode(
        _render_state(request.get("state")), add_special_tokens=True
    ).ids
    return {
        "answers": {
            name: _run_question(runtime, state_ids, question)
            for name, question in request["questions"].items()
        }
    }


def inline_transport(
    model_dir: str | os.PathLike[str], *, onnx_file: str | None = None
) -> DeciderTransport:
    """Return a transport that runs a Strands Decider pointer-head model in
    this process.

    Experimental. It can change or be removed in any release.

    The model folder holds ``strands_decider_config.json``, ``tokenizer.json``,
    ``calibration.json``, and the ONNX file that the config names. The
    transport reads the token window, temperatures, ordinal smoothing, and
    ONNX filename from those files. It loads one tokenizer and one ONNX
    session for the folder and ONNX filename on the first request, and shares
    them across calls and threads in the process.

    The transport needs the ``inline`` extra::

        pip install "aws-durable-execution-sdk-python-extensions[inline]"

    The model runs on the function's CPU and memory. The first request also
    loads the model, so it takes longer than later requests. ONNX inference
    cannot be cancelled. The transport adds no retry policy.

    Example::

        decide = decider(transport=inline_transport("/opt/model"))

    Args:
        model_dir: The folder that holds the model files.
        onnx_file: The ONNX filename inside ``model_dir``. The default is the
            ``onnx_file`` field of ``strands_decider_config.json``.
    """
    directory = os.path.abspath(os.fspath(model_dir))
    runtime: _Runtime | None = None
    lock = threading.Lock()

    def send(request: DeciderRequest) -> Any:
        nonlocal runtime
        if runtime is None:
            with lock:
                if runtime is None:
                    runtime = _runtime_for(directory, onnx_file)
        return _answer_request(runtime, request)

    return send
