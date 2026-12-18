"""Guard the set of local distributions exercised by compatibility tests."""

import hashlib
import importlib
import json
import sys
import zipfile
from pathlib import Path
from unittest.mock import Mock, call

import pytest


@pytest.fixture
def installer(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    return importlib.import_module("install_otel_test_wheels")


@pytest.mark.parametrize("legacy", [False, True])
def test_testing_wheel_is_installed_and_verified_in_both_lanes(
    installer, monkeypatch, legacy
):
    testing = installer.CORE + "-testing"
    expected = {installer.CORE, testing}
    if not legacy:
        expected.add(installer.OTEL)
    monkeypatch.setattr(
        sys, "argv", ["installer", "--legacy-plugin"] if legacy else ["installer"]
    )
    monkeypatch.setattr(
        installer, "built_wheel", lambda package: Path(package + ".whl")
    )
    run = Mock()
    verify = Mock()
    monkeypatch.setattr(installer.subprocess, "run", run)
    monkeypatch.setattr(installer, "verify", verify)
    monkeypatch.setattr(installer.importlib.metadata, "version", lambda _: "1.0.0")
    monkeypatch.setitem(
        sys.modules,
        installer.OTEL.replace("-", "_"),
        Mock(__file__="site-packages/otel/__init__.py"),
    )

    installer.main()

    install, check = run.call_args_list
    assert {arg for arg in install.args[0] if arg.endswith(".whl")} == {
        name + ".whl" for name in expected
    }
    assert check == call([sys.executable, "-m", "pip", "check"], check=True)
    verify.assert_has_calls(
        [call(Path(name + ".whl"), name) for name in expected], any_order=True
    )
    assert verify.call_count == len(expected)


@pytest.mark.parametrize("count", [0, 2])
def test_testing_wheel_must_be_unique(installer, monkeypatch, tmp_path, count):
    monkeypatch.setattr(installer, "ROOT", tmp_path)
    package = installer.CORE + "-testing"
    module = package.replace("-", "_")
    root = tmp_path / "packages" / package
    source = root / "src" / module
    source.mkdir(parents=True)
    (source / "__about__.py").write_text('__version__ = "1.0.0"')
    (root / "dist").mkdir()
    for index in range(count):
        (root / "dist" / f"{module}-1.0.0-{index}-py3-none-any.whl").touch()
    with pytest.raises(ValueError, match="Build exactly one"):
        installer.built_wheel(package)


@pytest.mark.parametrize("mismatch", ["hash", "source", "editable"])
def test_reject_mismatched_testing_install(installer, monkeypatch, tmp_path, mismatch):
    package = installer.CORE + "-testing"
    name = package.replace("-", "_") + "/__init__.py"
    wheel = tmp_path / "testing.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr(name, b"original")
    site = tmp_path / "site-packages"
    source = site / name
    source.parent.mkdir(parents=True)
    source.write_bytes(b"modified" if mismatch == "source" else b"original")
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    metadata = {
        "archive_info": {
            "hashes": {"sha256": "wrong" if mismatch == "hash" else digest}
        },
        "dir_info": {"editable": mismatch == "editable"},
    }
    installed = Mock()
    installed.read_text.return_value = json.dumps(metadata)
    installed.locate_file.side_effect = site.joinpath
    monkeypatch.setattr(
        installer.importlib.metadata, "distribution", lambda _: installed
    )
    with pytest.raises(AssertionError):
        installer.verify(wheel, package)
