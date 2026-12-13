#!/usr/bin/env python3
"""Re-derive the environment-local Genie ACL sidecar."""

from __future__ import annotations

import sys
from pathlib import Path

if not __package__:  # run by path: python3 shared/scripts/<name>.py; scripts.* needs shared/
    _SHARED_DIR = str(Path(__file__).resolve().parents[1])
    if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
        sys.path.insert(0, _SHARED_DIR)
from scripts import _shared_path  # noqa: E402
_shared_path.ensure()

from generate_abac import autofix_acl_groups  # noqa: E402


def main() -> int:
    if len(sys.argv) != 3:
        print("Usage: derive_genie_acls.py <generated-abac.tfvars> <env.tfvars>")
        return 2
    abac_path = Path(sys.argv[1])
    env_path = Path(sys.argv[2])
    if not abac_path.exists() or not env_path.exists():
        print("ERROR: generated ABAC and environment tfvars must both exist")
        return 1
    try:
        count = autofix_acl_groups(abac_path, env_path, reject_draft_acls=True)
    except ValueError as exc:
        print(f"ERROR: {exc}")
        return 1
    print(f"Derived ACL sidecar for {count} Genie agent(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
