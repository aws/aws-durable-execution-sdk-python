# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Missing-package errors for the inline transport's optional dependencies."""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

import pytest

from aws_durable_execution_sdk_python_extensions.ai import AiError
from aws_durable_execution_sdk_python_extensions.ai import (
    inline as inline_module,
)


FIXTURE_MODEL = Path(__file__).with_name("inline_fixture") / "model"


@pytest.mark.parametrize("package", ["numpy", "onnxruntime", "tokenizers"])
def test_missing_package_names_the_package(
    monkeypatch: pytest.MonkeyPatch, package: str
) -> None:
    real_import = importlib.import_module

    def blocked(name: str, package_name: str | None = None) -> object:
        if name == package:
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return real_import(name, package_name)

    monkeypatch.setattr(importlib, "import_module", blocked)

    with pytest.raises(AiError) as caught:
        inline_module._load_package(package)

    assert f"needs the {package} package" in str(caught.value)


def test_transport_reports_a_missing_runtime_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("numpy")
    real_import = importlib.import_module

    def blocked(name: str, package_name: str | None = None) -> object:
        if name == "onnxruntime":
            raise ModuleNotFoundError(
                "No module named 'onnxruntime'", name="onnxruntime"
            )
        return real_import(name, package_name)

    monkeypatch.setattr(importlib, "import_module", blocked)
    inline_module._clear_inline_cache()
    try:
        transport = inline_module.inline_transport(FIXTURE_MODEL)
        request: Any = {
            "model": "tiny-pointer",
            "state": "x",
            "questions": {"answer": {"type": "noul", "instructions": "x"}},
        }
        with pytest.raises(AiError) as caught:
            transport(request)
    finally:
        inline_module._clear_inline_cache()

    assert "needs the onnxruntime package" in str(caught.value)
