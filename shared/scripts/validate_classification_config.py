#!/usr/bin/env python3
"""Fail fast when the classification-only bootstrap has no usable footprint."""

import sys
from pathlib import Path

SHARED_ROOT = Path(__file__).resolve().parent.parent
if not __package__:  # run by path: python3 shared/scripts/<name>.py; scripts.* needs shared/
    _SHARED_DIR = str(Path(__file__).resolve().parents[1])
    if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
        sys.path.insert(0, _SHARED_DIR)
from scripts import _shared_path  # noqa: E402
_shared_path.ensure()

from scripts.hcl2_guard import import_hcl2  # noqa: E402
from genie_space_placeholder import _display_path, agent_files_placeholder_error, placeholder_error  # noqa: E402
from scripts.footprint import FootprintError, load_env_config, resolve_footprint


def main() -> int:
    path = Path(sys.argv[1])
    try:
        hcl2 = import_hcl2()
        with path.open() as handle:
            config = hcl2.load(handle)
    except OSError:
        print(f"ERROR: {_display_path(path)} not found; run make setup first", file=sys.stderr)
        return 1
    except Exception:  # the parser's message can quote the file, which may hold secrets
        print(f"ERROR: {_display_path(path)} is not valid HCL; fix it, then re-run this command", file=sys.stderr)
        return 1

    placeholder = agent_files_placeholder_error(path.parent) or placeholder_error(config, path)
    if placeholder:
        print(f"ERROR: {placeholder}", file=sys.stderr)
        return 1

    if config.get("enable_classification") is not True:
        print(f"ERROR: set enable_classification = true in {path}", file=sys.stderr)
        return 1

    try:
        tables = resolve_footprint(path.parent)
        # Agents in agents/<agent>.auto.tfvars count as much as inline ones.
        merged = load_env_config(path.parent)
    except FootprintError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    # An agent configured only by ID is fine: enable-classification discovers
    # its tables next (scripts/discover_agent_tables.py).
    agent_ids = [
        space.get("genie_space_id")
        for space in merged.get("genie_spaces") or []
        if isinstance(space, dict) and str(space.get("genie_space_id") or "").strip()
    ]
    if not tables and not agent_ids:
        print(
            "ERROR: define uc_tables (top-level or in genie_spaces), or set a Genie "
            f"agent's genie_space_id (its tables are discovered) in {path}",
            file=sys.stderr,
        )
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
