"""Protect the Core compatibility boundary for replay-state serialization."""

from pathlib import Path
import tomllib

from packaging.requirements import Requirement
import pytest


@pytest.mark.parametrize("dependency_source", ["runtime", "test"])
def test_core_dependency_requires_status_based_replay_children(
    dependency_source: str,
) -> None:
    package_root = Path(__file__).resolve().parents[1]
    metadata = tomllib.loads((package_root / "pyproject.toml").read_text())
    dependencies = {
        "runtime": metadata["project"]["dependencies"],
        "test": metadata["tool"]["hatch"]["envs"]["test"]["dependencies"],
    }[dependency_source]
    requirements = {
        requirement.name: requirement for requirement in map(Requirement, dependencies)
    }
    core = requirements["aws-durable-execution-sdk-python"]

    # These are fixed compatibility fixtures, not the current release versions.
    # Core 3.2.0 omits a completed context's false ReplayChildren and writes a
    # STARTED context's true one; Core 3.2.1 first serializes it by status.
    assert not core.specifier.contains("3.2.0")
    assert core.specifier.contains("3.2.1")
