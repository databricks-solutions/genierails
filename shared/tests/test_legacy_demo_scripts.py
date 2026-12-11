"""The legacy demo setup scripts (near-copies of each other) bind no unused names.

They shared one bug: the Genie Space PATCH bound its response to a name that
nothing read. This keeps all three (and any new copy) free of it.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DEMOS = sorted((ROOT / "shared" / "examples" / "legacy").glob("*/setup_demo.py"))


def test_all_three_legacy_demos_are_checked():
    assert {p.parent.name for p in DEMOS} >= {"asean_bank_demo", "aus_bank_demo", "india_bank_demo"}


@pytest.mark.parametrize("script", DEMOS, ids=lambda p: p.parent.name)
def test_with_targets_are_used(script):
    tree = ast.parse(script.read_text(), filename=str(script))
    unused = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.With, ast.AsyncWith)):
            continue
        read = {n.id for stmt in node.body for n in ast.walk(stmt)
                if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
        for item in node.items:
            if isinstance(item.optional_vars, ast.Name) and item.optional_vars.id not in read:
                unused.append(f"line {node.lineno}: {item.optional_vars.id}")
    assert not unused, f"{script.relative_to(ROOT)} binds unused names: {unused}"
