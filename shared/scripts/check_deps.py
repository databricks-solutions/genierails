#!/usr/bin/env python3
"""Make's runtime-dependency preflight: every package in shared/requirements.txt is installed.

Runs before anything that mutates (it is a prerequisite of
_guard-not-databricks-compute, which every applying, importing, destroying,
promoting or locking target requires), so a missing package stops make before
the account layer applies rather than in the data_access layer's masking
deploy. It reads installed-distribution metadata (what `pip install -r`
records) and imports nothing, so it is cheap at make parse time and runs no
package code. It checks only; GenieRails never installs packages itself.
"""
from __future__ import annotations

import importlib.metadata
import re
import sys
from pathlib import Path

if not __package__:  # run by path: python3 shared/scripts/<name>.py; scripts.* needs shared/
    _SHARED_DIR = str(Path(__file__).resolve().parents[1])
    if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
        sys.path.insert(0, _SHARED_DIR)
from scripts import _shared_path  # noqa: E402
_shared_path.ensure()

from scripts.dependencies import RUNTIME_REQUIREMENTS, install_hint  # noqa: E402
from scripts.hcl2_guard import Hcl2VersionError, assert_supported_hcl2  # noqa: E402


def pinned(path: Path = RUNTIME_REQUIREMENTS) -> dict[str, str]:
    """{package: version} for each `name==version` line of a requirements file."""
    return {m.group(1).lower(): m.group(2)
            for m in re.finditer(r"^([A-Za-z0-9_.-]+)==(\S+)", path.read_text(), re.M)}


def missing(path: Path = RUNTIME_REQUIREMENTS) -> list[str]:
    """The packages pinned in path that have no installed distribution."""
    absent = []
    for name in pinned(path):
        try:
            importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            absent.append(name)
    return absent


def main() -> int:
    absent = missing()
    if absent:
        print(f"ERROR: missing Python package(s): {', '.join(absent)}. GenieRails does not install "
              f"packages itself; install the pinned set with: {install_hint()}", file=sys.stderr)
        return 1
    try:
        assert_supported_hcl2()
    except Hcl2VersionError as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
