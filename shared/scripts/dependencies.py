"""Refuse to run, naming the install command, when a required package is missing.

GenieRails never pip-installs anything at import or run time: the package
versions it runs with are pinned in shared/requirements.txt (runtime),
shared/requirements-dev.txt (adds the unit-test runner) and
shared/requirements-integration.txt (adds the cloud SDKs integration testing
provisions with), and the operator installs them once into the Python that
runs make.
"""
from __future__ import annotations

import importlib
from pathlib import Path

SHARED = Path(__file__).resolve().parents[1]
RUNTIME_REQUIREMENTS = SHARED / "requirements.txt"
DEV_REQUIREMENTS = SHARED / "requirements-dev.txt"
INTEGRATION_REQUIREMENTS = SHARED / "requirements-integration.txt"


class MissingDependencyError(SystemExit):
    """A package GenieRails needs is not importable; the message says how to install it."""


def install_hint(requirements: Path = RUNTIME_REQUIREMENTS) -> str:
    return f"python3 -m pip install -r {requirements}"


def missing(modules: dict[str, str]) -> list[str]:
    """The pip names in {pip name: import name} whose module does not import."""
    absent = []
    for pip_name, import_name in modules.items():
        try:
            importlib.import_module(import_name)
        except ImportError:
            absent.append(pip_name)
    return absent


def require(modules: dict[str, str], requirements: Path = RUNTIME_REQUIREMENTS) -> None:
    """Raise MissingDependencyError unless every module in {pip name: import name} imports."""
    absent = missing(modules)
    if absent:
        raise MissingDependencyError(
            f"ERROR: missing Python package(s): {', '.join(absent)}. GenieRails does not "
            f"install packages itself; install the pinned set with: {install_hint(requirements)}"
        )
