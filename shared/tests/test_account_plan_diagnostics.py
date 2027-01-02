"""A refused account plan names what it would change: resource addresses and actions, never values.

_guard-account-plan-empty (apply's account step in rehearse/release) and
release-plan's saved account plan keep their error text and exit codes; on a
non-empty plan they now also print scripts/plan_changes.py's list, from
``terraform show -json`` of a saved plan. The guard's own probe is unchanged
(plan -detailed-exitcode, nothing saved); only when it refuses does it save a
second plan in a private temporary directory, removed on exit. Real make runs the real recipes against the
test_release_gate_make harness with a fake account ROOT_RUNNER whose plan and
show output carry secrets the output must never contain.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import plan_changes
from tests.test_release_gate_make import Make, repo  # noqa: F401 (fixture)

SECRET = "dapi-test-only-secret-0123"
GUARD_ERROR = "ERROR: account plan is non-empty; rehearse/release may only add allowed treatment-tag values."
GUARD_NEXT = "Run 'make account-plan', get its manifest approved, then 'make apply-account' in the operations stage."
TAG_POLICY = 'module.account.databricks_tag_policy.policies["gr_treatment"]'
MEMBER = 'module.account.databricks_group_member.members["champion_full_abc123|42"]'

SHOW = {
    "format_version": "1.2",
    "variables": {"databricks_client_secret": {"value": SECRET}},
    "resource_changes": [
        {"address": TAG_POLICY, "type": "databricks_tag_policy",
         "change": {"actions": ["create"], "before": None,
                    "after": {"tag_key": "gr_treatment", "description": SECRET, "values": [{"name": "redact"}]}}},
        {"address": MEMBER, "type": "databricks_group_member",
         "change": {"actions": ["delete", "create"], "before": {"member_id": SECRET}, "after": {"member_id": "43"}}},
        {"address": 'module.account.data.databricks_group.consumed["champion_full_abc123"]',
         "change": {"actions": ["read"], "after": {"display_name": SECRET}}},
        {"address": "module.account.databricks_group.unchanged", "change": {"actions": ["no-op"]}},
    ],
    "output_changes": {"tag_policy_keys": {"actions": ["update"], "before": [], "after": [SECRET]},
                       "group_names": {"actions": ["no-op"], "before": [], "after": []}},
}

# The account root as the guard sees it: plan saves a plan file (holding a secret, as real ones
# do: the provider's client secret) and exits RC; show prints SHOW (or SHOW_TEXT) for that file.
RUNNER = r'''#!{python}
import json, os, stat, sys
from pathlib import Path
args = sys.argv[1:]
record = {{"args": args}}
if args[:1] == ["account"] and args[2] == "plan":
    out = next((a[len("-out="):] for a in args if a.startswith("-out=")), None)
    if out:
        Path(out).write_text("SAVED-PLAN {secret}")
        record |= {{"out": out, "dir_mode": oct(stat.S_IMODE(Path(out).parent.stat().st_mode)),
                   "file_mode": oct(stat.S_IMODE(Path(out).stat().st_mode))}}
    with open({log!r}, "a") as log:
        log.write(json.dumps(record) + "\n")
    sys.exit({rc})
if args[:1] == ["account"] and args[2] == "show":
    with open({log!r}, "a") as log:
        log.write(json.dumps(record) + "\n")
    if not Path(args[-1]).read_text().startswith("SAVED-PLAN"):
        sys.exit(1)
    print({show!r})
    sys.exit({show_rc})
sys.exit(0)
'''


def _runner(make: Make, *, rc: int, show: str = json.dumps(SHOW), show_rc: int = 0) -> tuple[Path, Path]:
    log = make.tmp / "account-runner.jsonl"
    return make._write("account-runner", RUNNER.format(python=sys.executable, secret=SECRET, log=str(log), rc=rc,
                                                       show=show, show_rc=show_rc)), log


def _records(log: Path) -> list[dict]:
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


@pytest.fixture
def gmake(tmp_path, repo):
    return Make(tmp_path, repo)


def test_a_non_empty_account_plan_names_its_addresses_and_actions_but_no_values(gmake):
    runner, log = _runner(gmake, rc=2)
    result = gmake("_guard-account-plan-empty", "dev", root_runner=runner)
    out = result.stdout + result.stderr
    assert result.returncode == 2, out  # make's code for the recipe's exit 1, as before
    assert GUARD_ERROR in result.stderr and GUARD_NEXT in result.stderr
    assert result.stderr.index(GUARD_ERROR) < result.stderr.index(GUARD_NEXT) < result.stderr.index(TAG_POLICY)
    assert f"  {TAG_POLICY}: create\n" in result.stderr
    assert f"  {MEMBER}: delete,create\n" in result.stderr
    assert "data.databricks_group.consumed" not in out and "unchanged" not in out  # reads and no-ops: not changes
    assert "Terraform outputs change (names only): tag_policy_keys\n" in result.stderr
    assert "values are not shown" in result.stderr
    assert SECRET not in out and "redact" not in out and '"43"' not in out
    probe, plan, show = _records(log)
    # The probe is today's (nothing saved); the refusal then saves a plan to list its changes.
    assert probe["args"] == ["account", "account", "plan", "-input=false", "-detailed-exitcode"]
    assert plan["args"][:4] == ["account", "account", "plan", "-input=false"]
    # Saved in a private temp dir (0700, plan 0600 under umask 077), shown, then removed on exit.
    assert plan["dir_mode"] == "0o700" and plan["file_mode"] == "0o600"
    assert show["args"] == ["account", "account", "show", "-json", plan["out"]]
    assert not Path(plan["out"]).parent.exists()


def test_an_empty_account_plan_passes_silently_and_leaves_no_plan_behind(gmake):
    runner, log = _runner(gmake, rc=0)
    result = gmake("_guard-account-plan-empty", "dev", root_runner=runner)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "account plan" not in (result.stdout + result.stderr).lower()
    [probe] = _records(log)  # nothing saved, nothing shown
    assert "out" not in probe


def test_a_failed_account_plan_keeps_its_error_and_exit_code(gmake):
    runner, log = _runner(gmake, rc=1)
    result = gmake("_guard-account-plan-empty", "dev", root_runner=runner)
    assert result.returncode == 2 and "ERROR: account plan failed." in result.stderr
    assert GUARD_ERROR not in result.stderr
    [probe] = _records(log)
    assert "out" not in probe


@pytest.mark.parametrize("show,show_rc", [("not json", 0), ("", 1), ("[1, 2]", 0)])
def test_an_unreadable_show_still_refuses_with_todays_message(gmake, show, show_rc):
    runner, log = _runner(gmake, rc=2, show=show, show_rc=show_rc)
    result = gmake("_guard-account-plan-empty", "dev", root_runner=runner)
    assert result.returncode == 2
    assert GUARD_ERROR in result.stderr and GUARD_NEXT in result.stderr
    assert "(could not list them: terraform show -json gave no readable plan)" in result.stderr
    assert SECRET not in result.stdout + result.stderr
    assert not Path(_records(log)[1]["out"]).parent.exists()


def test_release_plan_names_a_non_empty_account_plans_changes(gmake, tmp_path):
    """release-plan's account plan (refused later by release_gate manifest-write) names what it changes."""
    runner, log = _runner(gmake, rc=2)
    plan_dir = tmp_path / "plans"
    plan_dir.mkdir(mode=0o700)
    result = gmake("_release-plan-roots", "prod", f"PLAN_DIR={plan_dir}", root_runner=runner)
    out = result.stdout + result.stderr
    assert "The account plan is not empty (release-plan will refuse it); its changes" in result.stderr
    assert f"  {TAG_POLICY}: create\n" in result.stderr and SECRET not in out
    assert json.loads((plan_dir / "account.json").read_text()) == {"file": "account.tfplan", "changes": True}
    shows = [r for r in _records(log) if r["args"][2] == "show"]
    assert shows and shows[0]["args"][-1] == str(plan_dir / "account.tfplan")


def test_release_plan_prints_nothing_extra_for_an_empty_account_plan(gmake, tmp_path):
    runner, log = _runner(gmake, rc=0)
    plan_dir = tmp_path / "plans"
    plan_dir.mkdir(mode=0o700)
    result = gmake("_release-plan-roots", "prod", f"PLAN_DIR={plan_dir}", root_runner=runner)
    assert "account plan is not empty" not in result.stdout + result.stderr
    assert not [r for r in _records(log) if r["args"][2] == "show"]


# -- scripts/plan_changes.py ----------------------------------------------------------

def test_describe_lists_only_changes_and_output_names():
    assert plan_changes.describe(SHOW) == [
        f"  {TAG_POLICY}: create",
        f"  {MEMBER}: delete,create",
        "  Terraform outputs change (names only): tag_policy_keys",
    ]


def test_describe_an_outputs_only_plan_says_so():
    data = {"resource_changes": [{"address": "x.y", "change": {"actions": ["no-op"]}}],
            "output_changes": {"group_ids": {"actions": ["create"], "after": {"g": SECRET}}}}
    assert plan_changes.describe(data) == [
        "  No resource changes; only Terraform outputs change (names only): group_ids"]
    assert plan_changes.describe({}) == ["  (the saved plan lists no resource or output change)"]


def test_describe_never_prints_control_characters_from_an_address():
    data = {"resource_changes": [{"address": 'a["x\x1b[2Jy\n"]', "change": {"actions": ["create"]}}]}
    assert plan_changes.describe(data) == ['  a["x?[2Jy?"]: create']


def test_the_cli_reads_show_json_on_stdin():
    proc = subprocess.run([sys.executable, str(Path(plan_changes.__file__)), "Heading"], input=json.dumps(SHOW),
                          capture_output=True, text=True)
    assert proc.returncode == 0
    assert proc.stdout.startswith("Heading (addresses and actions only; values are not shown):\n")
    assert SECRET not in proc.stdout
    bad = subprocess.run([sys.executable, str(Path(plan_changes.__file__))], input="{", capture_output=True, text=True)
    assert bad.returncode == 1 and "could not list them" in bad.stdout
