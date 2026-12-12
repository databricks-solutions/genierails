#!/usr/bin/env python3
"""Small, testable helpers used by Makefile.shared recipes."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

if not __package__:  # run by path: python3 shared/scripts/<name>.py; scripts.* needs shared/
    _SHARED_DIR = str(Path(__file__).resolve().parents[1])
    if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
        sys.path.insert(0, _SHARED_DIR)
from scripts import _shared_path  # noqa: E402
_shared_path.ensure()

DETERMINISTIC_BEGIN = "# GENIERAILS_DETERMINISTIC_DEFAULTS_BEGIN\n"
DETERMINISTIC_END = "# GENIERAILS_DETERMINISTIC_DEFAULTS_END\n"


def load_hcl(path: str) -> dict:
    import hcl2

    with open(path) as handle:
        return hcl2.load(handle)


def governance_mode(path: str) -> str:
    return str(load_hcl(path).get("governance_mode", "deterministic"))


def cmd_strip_deterministic_defaults(args: argparse.Namespace) -> int:
    path = Path(args.path)
    text = path.read_text()
    before, rest = text.split(DETERMINISTIC_BEGIN, 1)
    _, after = rest.split(DETERMINISTIC_END, 1)
    path.write_text(before + after.lstrip("\n"))
    return 0


def cmd_validate_sections(args: argparse.Namespace) -> int:
    config = load_hcl(args.path)
    bad = [name for name in args.forbid if config.get(name)]
    if bad:
        print(args.message + ", ".join(bad))
        if args.hint:
            print(args.hint)
        return 1
    return 0


def cmd_manage_groups_false(args: argparse.Namespace) -> int:
    if load_hcl(args.path).get("manage_groups", False) is False:
        return 0
    print("Workspace env.auto.tfvars must not set manage_groups = true. Manage groups in envs/account instead.")
    return 1


def cmd_hcl2_guard(_args: argparse.Namespace) -> int:
    from scripts.hcl2_guard import assert_supported_hcl2

    assert_supported_hcl2()
    return 0


def cmd_valid_deployer(args: argparse.Namespace) -> int:
    from deployer_identity import validation_errors

    return 1 if validation_errors(load_hcl(args.path)) else 0


def cmd_follows_walkthrough(args: argparse.Namespace) -> int:
    from walkthrough_marker import follows_walkthrough

    return 0 if follows_walkthrough(Path(args.path)) else 1


def cmd_has_access_placeholders(args: argparse.Namespace) -> int:
    groups = load_hcl(args.path).get("access_tier_groups", [])
    return 0 if any(str(group).startswith("<") for group in groups) else 1


def cmd_promote_from(args: argparse.Namespace) -> int:
    print(load_hcl(args.path).get("promote_from") or "dev")
    return 0


def cmd_governance_mode(args: argparse.Namespace) -> int:
    print(governance_mode(args.path))
    return 0


def has_configured_agents(path: str, config: dict) -> bool:
    import glob
    import os

    return bool(
        config.get("genie_spaces")
        or config.get("genie_space_id")
        or config.get("genie_space_title")
        or glob.glob(os.path.join(os.path.dirname(path), "agents", "*.auto.tfvars"))
    )


def cmd_governance_only(args: argparse.Namespace) -> int:
    config = load_hcl(args.path)
    print(
        int(
            config.get("governance_mode", "deterministic") == "deterministic"
            and not has_configured_agents(args.path, config)
        )
    )
    return 0


def cmd_is_deterministic(args: argparse.Namespace) -> int:
    print(int(governance_mode(args.path) == "deterministic"))
    return 0


def cmd_has_agents(args: argparse.Namespace) -> int:
    config = load_hcl(args.path)
    state = json.load(sys.stdin) or {}
    in_state = any(str(item.get("name", "")).startswith("genie_space") for item in state.get("resources", []))
    print(int(has_configured_agents(args.path, config) or in_state))
    return 0


def cmd_saved_grant_changes(args: argparse.Namespace) -> int:
    with open(args.path) as handle:
        steps = json.load(handle)["steps"]
    print(int(any(step.get("phase") == "grant" and step.get("changes") for step in steps)))
    return 0


def cmd_json_final(args: argparse.Namespace) -> int:
    with open(args.path) as handle:
        print(int(json.load(handle)["final"]))
    return 0


def cmd_catalog_map_flags(args: argparse.Namespace) -> int:
    pairs = [pair.strip() for pair in args.catalog_map.split(",") if "=" in pair]
    print(" ".join("--map " + pair for pair in pairs))
    return 0


def cmd_append_import_record(args: argparse.Namespace) -> int:
    record = {"kind": "import", "layer": "data_access", "address": args.address, "id": args.resource_id}
    with open(args.path, "a") as handle:
        handle.write(json.dumps(record) + "\n")
    return 0


def cmd_filter_lines(args: argparse.Namespace) -> int:
    import re

    pattern = re.compile(args.pattern)
    for line in sys.stdin:
        if pattern.match(line.strip()):
            print(line.strip())
    return 0


def cmd_state_key(_args: argparse.Namespace) -> int:
    text = sys.stdin.read().strip()
    start = text.find('["')
    end = text.rfind('"]')
    print(text[start + 2 : end] if start != -1 and end != -1 else "")
    return 0


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    sub = result.add_subparsers(dest="command", required=True)

    def command(name: str, function: object) -> argparse.ArgumentParser:
        item = sub.add_parser(name)
        item.set_defaults(function=function)
        return item

    item = command("strip-deterministic-defaults", cmd_strip_deterministic_defaults)
    item.add_argument("path")
    item = command("validate-sections", cmd_validate_sections)
    item.add_argument("path")
    item.add_argument("--forbid", action="append", required=True)
    item.add_argument("--message", required=True)
    item.add_argument("--hint")
    for name, function in (
        ("manage-groups-false", cmd_manage_groups_false),
        ("has-access-placeholders", cmd_has_access_placeholders),
        ("promote-from", cmd_promote_from),
        ("governance-mode", cmd_governance_mode),
        ("governance-only", cmd_governance_only),
        ("is-deterministic", cmd_is_deterministic),
        ("has-agents", cmd_has_agents),
        ("saved-grant-changes", cmd_saved_grant_changes),
        ("json-final", cmd_json_final),
        ("valid-deployer", cmd_valid_deployer),
        ("follows-walkthrough", cmd_follows_walkthrough),
    ):
        item = command(name, function)
        item.add_argument("path")
    item = command("catalog-map-flags", cmd_catalog_map_flags)
    item.add_argument("catalog_map")
    item = command("append-import-record", cmd_append_import_record)
    item.add_argument("path")
    item.add_argument("address")
    item.add_argument("resource_id")
    item = command("filter-lines", cmd_filter_lines)
    item.add_argument("pattern")
    command("state-key", cmd_state_key)
    command("hcl2-guard", cmd_hcl2_guard)
    return result


def main() -> int:
    args = parser().parse_args()
    return args.function(args)


if __name__ == "__main__":
    raise SystemExit(main())
