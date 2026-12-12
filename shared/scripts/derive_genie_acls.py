#!/usr/bin/env python3
"""Re-derive the environment-local Genie ACL sidecar."""

from __future__ import annotations

import sys
from pathlib import Path

if __package__:  # imported as scripts.<name>
    from . import _shared_path
else:  # run by path: python3 shared/scripts/<name>.py
    import _shared_path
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
