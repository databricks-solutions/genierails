#!/usr/bin/env python3
"""Name what a refused Terraform plan would change: resource addresses and actions, never values.

Reads ``terraform show -json <saved plan>`` on stdin and prints one line per
resource change (``  <address>: <actions>``), then the names (not values) of
changing root outputs. Nothing else from the plan is printed: no attribute,
variable or output value, so credentials and tag values in the plan never reach
the log. Used by make's account-plan refusals (_guard-account-plan-empty and
release-plan's saved account plan), which keep their own error text and exit
codes; this only adds the list. Unreadable input prints a one-line note and
exits 1, which the callers ignore.
"""
from __future__ import annotations

import json
import re
import sys
from typing import Mapping

_UNPRINTABLE = re.compile(r"[\x00-\x1f\x7f]")
_UNCHANGED = {"no-op", "read"}


def _clean(text: object) -> str:
    return _UNPRINTABLE.sub("?", str(text))


def describe(data: Mapping) -> list[str]:
    """The plan's changing resource addresses and actions, then its changing output names."""
    lines = []
    for item in data.get("resource_changes") or []:
        if not isinstance(item, Mapping):
            continue
        actions = [str(a) for a in ((item.get("change") or {}).get("actions") or [])]
        if not actions or set(actions) <= _UNCHANGED:
            continue
        lines.append(f"  {_clean(item.get('address') or '(no address)')}: {_clean(','.join(actions))}")
    outputs = sorted(
        _clean(name) for name, change in (data.get("output_changes") or {}).items()
        if isinstance(change, Mapping) and set(change.get("actions") or ["no-op"]) - _UNCHANGED)
    if outputs:
        label = "  Terraform outputs change" if lines else "  No resource changes; only Terraform outputs change"
        lines.append(f"{label} (names only): {', '.join(outputs)}")
    if not lines:
        lines.append("  (the saved plan lists no resource or output change)")
    return lines


def main(argv: list[str] | None = None) -> int:
    heading = (argv if argv is not None else sys.argv[1:]) or ["Planned changes"]
    print(f"{heading[0]} (addresses and actions only; values are not shown):")
    try:
        data = json.loads(sys.stdin.read())
        if not isinstance(data, Mapping):
            raise ValueError("not a JSON object")
    except (ValueError, UnicodeDecodeError):
        print("  (could not list them: terraform show -json gave no readable plan)")
        return 1
    print("\n".join(describe(data)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
