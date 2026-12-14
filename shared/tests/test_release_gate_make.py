"""make wiring of release gating (rollout step 9): rehearse, release-plan, release (current or MANIFEST=), maintain.

Real make runs the real recipes and release_gate.py against a git checkout
in tmp_path (tests/test_release_gate.py's Repo). Recursive makes, Terraform
and every live check are stubs that record their calls, so nothing reaches
Databricks.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

import pytest

from scripts import environment_lock
from scripts import release_gate as rg
from scripts import sticky_governance
from tests import script_stubs
from tests import test_prod_coverage_gap_fix as uc
from tests.test_release_gate import (DEV_ENV, EMPTY_ABAC, PROD_ENV, Repo, SHAPE_DEPLOYER, SHAPE_OWNER,
                                     SHAPE_TABLES, SHAPE_TIERS, _shape_generated_groups, _write_shape)

ROOT = Path(__file__).resolve().parents[2]
LEGACY_ENV = 'governance_mode = "legacy"\npromote_from = "dev"\n'

MAKE_STUB = r'''#!{python}
"""Recursive make: records its arguments; _release-plan-roots saves fake plans."""
import json, hashlib, os, sys
from pathlib import Path
args = sys.argv[1:]
with open({log!r}, "a") as log:
    log.write(json.dumps(args) + "\n")
if {fail!r} and {fail!r} in args:
    sys.exit(1)
if set(args) & (set({passthrough!r}) | {{"_account-plan-locked"}}):
    # Run the real recipe (its own recursive makes come back to this stub via MAKEFLAGS).
    os.execvp("make", ["make", *args])
if "_release-plan-roots" in args:
    plan_dir = Path(next(a.split("=", 1)[1] for a in args if a.startswith("PLAN_DIR=")))
    (plan_dir / "account.tfplan").write_bytes(b"account")
    (plan_dir / "account.json").write_text('{{"file": "account.tfplan", "changes": false}}')
    (plan_dir / "workspace.tfplan").write_bytes(b"workspace")
    (plan_dir / "workspace.json").write_text('{{"file": "workspace.tfplan", "changes": true}}')
    if Path({imports!r}).exists():  # imports and stale-tag cleanups import_existing.sh --record found
        (plan_dir / "imports.jsonl").write_text(Path({imports!r}).read_text())
    da = plan_dir / "data_access"
    da.mkdir()
    (da / "00-grant.tfplan").write_bytes(b"grant")
    (da / "phases.json").write_text(json.dumps({{
        "transition": {{"from": "a", "to": "a", "retain": "", "retire": "", "tier_move": False,
                       "phases": ["create", "grant"], "completed": [], "resumed": False}},
        "steps": [{{"phase": "grant", "kind": "apply", "file": "00-grant.tfplan",
                   "sha256": hashlib.sha256(b"grant").hexdigest(), "changes": True}}],
        "final": True}}))
'''

EMPTY_ACCOUNT_PROBE = """#!/bin/sh
if [ "$1" = account ] && [ "$3" = plan ]; then
    case " $* " in *" -out="*) ;; *) exit 0 ;; esac
fi
exec {runner} "$@"
"""

RECORDER = r'''#!{python}
import json, sys
from pathlib import Path
with open({log!r}, "a") as log:
    log.write(json.dumps([{name!r}] + sys.argv[1:]) + "\n")
args = sys.argv[1:]
if {name!r} == "runner" and len(args) >= 3 and args[0] == "account" and args[2] == "plan":
    for arg in args:
        if arg.startswith("-out="):
            Path(arg.split("=", 1)[1]).write_bytes(b"account saved plan")
    sys.exit(2)
if {name!r} == "runner" and len(args) >= 3 and args[0] == "account" and args[2] == "show":
    print(json.dumps({{"resource_changes": [{{"change": {{"actions": ["create"]}}}}]}}))
    sys.exit(0)
if {name!r} == "reports" and "--plan-dir" in args:
    Path(args[args.index("--plan-dir") + 1], "reports.json").write_text(json.dumps({{"ok": True}}))
if {name!r} == "live":
    print(Path({live!r}).read_text().strip())
sys.exit(int(Path({rc!r}).read_text()) if Path({rc!r}).exists() else 0)
'''

WORKSPACE_PLAN_RUNNER = r'''#!{python}
import json, os, stat, sys
from pathlib import Path
args = sys.argv[1:]
with open({log!r}, "a") as handle:
    handle.write(json.dumps(args) + "\n")
command = args[2]
if command == "plan":
    out = next(Path(arg.split("=", 1)[1]) for arg in args if arg.startswith("-out="))
    out.write_bytes(b"saved workspace plan")
    if os.environ.get("WORKSPACE_PLAN_PROBE"):
        with open(os.environ["WORKSPACE_PLAN_PROBE"], "a") as probe:
            probe.write(json.dumps({{
                "path": str(out),
                "mode": stat.S_IMODE(out.stat().st_mode),
                "dir_mode": stat.S_IMODE(out.parent.stat().st_mode),
            }}) + "\n")
    print("Terraform will perform the following actions:\n  # visible change\n\nPlan: 1 to add, 0 to change, 0 to destroy.")
    print(f"\nSaved the plan to: {{out}}\n\nTo perform exactly these actions, run the following command to apply:\n    terraform apply \"{{out}}\"")
    if os.environ.get("WORKSPACE_PLAN_FAIL_AFTER_WRITE"):
        raise SystemExit(1)
elif command == "show":
    print(Path(os.environ["WORKSPACE_SHOW_JSON"]).read_text())
    raise SystemExit({show_rc})
else:
    raise SystemExit(f"unexpected runner command: {{args}}")
'''

FIRST_RELEASE_REPORTS = r'''#!{python}
import json, sys
from pathlib import Path
sys.path.insert(0, {shared!r})
from scripts import release_gate as rg
from reader_inventory import FakeSource, Grant

args = sys.argv[1:]
env_dir = Path(args[args.index("--env-dir") + 1])
env = args[args.index("--env") + 1]
plan_dir = Path(args[args.index("--plan-dir") + 1])
tables, tiers = {tables!r}, {tiers!r}
catalog, schema = tables[0].split(".")[:2]
schema_name = f"{{catalog}}.{{schema}}"
owners = {{("CATALOG", catalog): {owner!r}, ("SCHEMA", schema_name): {owner!r}}}
owners.update({{("TABLE", table): {owner!r} for table in tables}})
grants = [Grant("CATALOG", catalog, {deployer!r}, "SELECT"),
          Grant("CATALOG", catalog, {deployer!r}, "MANAGE"),
          Grant("SCHEMA", schema_name, {deployer!r}, "SELECT")]
grants += [Grant("TABLE", table, {deployer!r}, "SELECT") for table in tables]
source = FakeSource(grant_rows=grants, owners=owners, groups={{}}, admins={{{owner!r}}}, deployer={deployer!r})
report = rg.reports(env_dir, env, reader_source=lambda: source,
                    account_group_source=lambda: {{tier: set() for tier in tiers}})
(plan_dir / "reports.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
Path({capture!r}).write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
rg.print_reports(report)
raise SystemExit(0 if report["ok"] else 1)
'''


def _legacy(text: str) -> str:
    """Env config with no governance_mode was legacy before deterministic became the default."""
    return text if "governance_mode" in text else 'governance_mode = "legacy"\n' + text


class Make:
    def __init__(self, tmp_path: Path, repo: Repo, cloud: str = "aws", fail: str = "", passthrough=()):
        self.tmp, self.repo, self.cloud = tmp_path, repo, cloud
        self.log = tmp_path / "calls.jsonl"
        self.live = tmp_path / "live.txt"
        self.live.write_text("live-1\n")
        self.imports = tmp_path / "imports.jsonl"
        self.make = self._write("make-stub", MAKE_STUB.format(python=sys.executable, log=str(self.log), fail=fail,
                                                              passthrough=list(passthrough),
                                                              imports=str(self.imports)))
        self.stubs = {name: self._recorder(name) for name in
                      ("staged", "gate", "runner", "reports", "live", "inventory", "classification", "audit",
                       "check")}

    def _write(self, name: str, text: str) -> Path:
        path = self.tmp / name
        path.write_text(text)
        path.chmod(0o755)
        return path

    def _recorder(self, name: str) -> Path:
        return self._write(f"{name}-stub", RECORDER.format(python=sys.executable, log=str(self.log), name=name,
                                                           live=str(self.live), rc=str(self.tmp / f"{name}.rc")))

    def empty_account_runner(self) -> Path:
        """ROOT_RUNNER whose account plan without -out= (make release's account probe at a terminal) finds no
        changes, as after the account layer was applied; every other call goes to the runner stub."""
        return self._write("empty-account-probe", EMPTY_ACCOUNT_PROBE.format(runner=self.stubs["runner"]))

    def exit_code(self, name: str, rc: int) -> None:
        (self.tmp / f"{name}.rc").write_text(str(rc))

    def script_stubs(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        """The live checks, stubbed below make (the helpers themselves can't be overridden)."""
        return {
            "table_readers.py check": "true", "group_map.py": "true", "deployer_identity.py": "true",
            "saved_settings.py verify-key": "true", "staged_policy_apply.py confirm": "true",
            "external_mask_inventory.py": str(self.stubs["inventory"]),
            "classification_completeness.py check": str(self.stubs["classification"]),
            "release_gate.py live-snapshot": str(self.stubs["live"]),
            "release_gate.py reports": str(self.stubs["reports"]),
            "staged_policy_apply.py": str(self.stubs["staged"]), "coverage_gate.py": str(self.stubs["gate"]),
            "audit_schema_drift.py": str(self.stubs["audit"]),
            # make check's scratch run (tests/test_check_target.py runs it for real).
            "check_env.py": str(self.stubs["check"]), **(extra or {}),
        }

    def __call__(self, target: str, env: str, *extra: str, cwd: Path | None = None, **kwargs):
        args, environ = self.command(target, env, *extra, **kwargs)
        return subprocess.run(args, cwd=cwd or ROOT / self.cloud, text=True, capture_output=True, env=environ)

    def command(self, target: str, env: str, *extra: str, stub_make: bool = True, ci: bool = False,
                stubs: dict[str, str] | None = None, environ_extra: dict[str, str] | None = None,
                root_runner: Path | None = None) -> tuple[list[str], dict[str, str]]:
        """The make command line and environment __call__ runs (e.g. to run it on a pty instead)."""
        env_dir = self.repo.cloud / "envs" / env
        args = ["make", "--no-print-directory", target, f"ENV={env}", f"ENV_DIR={env_dir}",
                f"ACCOUNT_ENV_DIR={self.repo.cloud / 'envs' / 'account'}",
                f"ROOT_RUNNER={root_runner or self.stubs['runner']}", *extra]
        if stub_make:
            args.append(f"MAKE={self.make}")
        bin_dir = script_stubs.install(self.tmp / "stub-bin", self.script_stubs(stubs))
        environ = {k: v for k, v in script_stubs.without_ci(os.environ).items()
                   if k not in ("MAKEFLAGS", "MAKELEVEL", "VERIFY_KEY_COLUMN", "APPLY_FLAGS", "MANIFEST")}
        environ |= self.repo.env | ({"CI": "true"} if ci else {}) | (environ_extra or {})
        environ["PATH"] = f"{bin_dir}:{environ['PATH']}"
        return args, environ

    def all_calls(self) -> list[list[str]]:
        if not self.log.exists():
            return []
        # Drop the scratch promote-to the receipt digest runs (make -C <scratch> promote-to).
        return [c for c in map(json.loads, self.log.read_text().splitlines()) if c[:1] != ["-C"]]

    def calls(self) -> list[list[str]]:
        """all_calls minus make check, which rehearse and release-plan run first (tested on its own below)."""
        return [c for c in self.all_calls() if c[:1] != ["check"]]

    def names(self) -> list[str]:
        return [next((a for a in c if not a.startswith("-") and "=" not in a), "?") for c in self.calls()]

    def reset(self) -> None:
        self.log.unlink(missing_ok=True)


def _workspace_plan_runner(tmp_path: Path, show: dict | str, show_rc: int = 0) -> tuple[Path, Path]:
    log, shown = tmp_path / "workspace-runner.jsonl", tmp_path / "workspace-show.json"
    shown.write_text(json.dumps(show) if isinstance(show, dict) else show)
    runner = tmp_path / "workspace-plan-runner"
    runner.write_text(WORKSPACE_PLAN_RUNNER.format(python=sys.executable, log=str(log), show_rc=show_rc))
    runner.chmod(0o755)
    return runner, shown


@pytest.fixture
def repo(tmp_path, monkeypatch):
    return Repo(tmp_path, monkeypatch)


@pytest.mark.parametrize("after,suppressed", [([], True), (["auditors"], False)])
def test_workspace_plan_layer_suppresses_only_stale_widening_and_never_prints_deleted_plan_hint(
        tmp_path, repo, after, suppressed):
    make = Make(tmp_path, repo)
    (repo.prod / "agents").mkdir()
    (repo.prod / "agents" / "Sales.auto.tfvars").write_text(
        'genie_space_id = ""\nacl_groups = ["analysts"]\n'
        'uc_tables = ["prod_cat.sales.customers"]\nsql_warehouse_id = "wh"\n')
    (repo.prod / "abac.auto.tfvars").write_text(EMPTY_ABAC)
    show = {"resource_changes": [], "output_changes": {
        "genie_space_can_run_widening": {
            "actions": ["update"], "before": {"sales": ["analysts"]}, "after": {"sales": after}},
        "genie_space_missing_grants": {
            "actions": ["no-op"], "before": {"sales": []}, "after": {"sales": []}},
    }}
    runner, shown = _workspace_plan_runner(tmp_path, show)
    result = make("_plan-layer", "prod", "LAYER=workspace", "TARGET_ENV=prod",
                  f"LAYER_ENV_DIR={repo.prod}", root_runner=runner,
                  environ_extra={"WORKSPACE_SHOW_JSON": str(shown)})
    assert result.returncode == 0, result.stdout + result.stderr
    if suppressed:
        assert "No changes. No resource changes" in result.stdout
        assert "# visible change" not in result.stdout
    else:
        assert "# visible change" in result.stdout
        assert "No changes. No resource changes" not in result.stdout
    assert "Saved the plan to:" not in result.stdout
    calls = [json.loads(line) for line in (tmp_path / "workspace-runner.jsonl").read_text().splitlines()]
    assert [call[2] for call in calls if call[2] in ("plan", "show")] == ["plan", "show"]


def test_workspace_plan_layer_prints_the_plan_when_show_output_is_not_json(tmp_path, repo):
    make = Make(tmp_path, repo)
    (repo.prod / "agents").mkdir()
    (repo.prod / "agents" / "Sales.auto.tfvars").write_text(
        'genie_space_id = ""\nacl_groups = ["analysts"]\n'
        'uc_tables = ["prod_cat.sales.customers"]\nsql_warehouse_id = "wh"\n')
    (repo.prod / "abac.auto.tfvars").write_text(EMPTY_ABAC)
    runner, shown = _workspace_plan_runner(tmp_path, "not terraform json\n")
    result = make("_plan-layer", "prod", "LAYER=workspace", "TARGET_ENV=prod",
                  f"LAYER_ENV_DIR={repo.prod}", root_runner=runner,
                  environ_extra={"WORKSPACE_SHOW_JSON": str(shown)})
    assert result.returncode == 0, result.stdout + result.stderr
    assert "# visible change" in result.stdout
    assert "Saved the plan to:" not in result.stdout


def test_workspace_plan_layer_prints_the_plan_when_show_fails_with_stale_only_json(tmp_path, repo):
    make = Make(tmp_path, repo)
    (repo.prod / "agents").mkdir()
    (repo.prod / "agents" / "Sales.auto.tfvars").write_text(
        'genie_space_id = ""\nacl_groups = ["analysts"]\n'
        'uc_tables = ["prod_cat.sales.customers"]\nsql_warehouse_id = "wh"\n')
    (repo.prod / "abac.auto.tfvars").write_text(EMPTY_ABAC)
    stale_only = {"resource_changes": [], "output_changes": {
        "genie_space_can_run_widening": {
            "actions": ["update"], "before": {"sales": ["analysts"]}, "after": {"sales": []}},
    }}
    runner, shown = _workspace_plan_runner(tmp_path, stale_only, show_rc=1)
    result = make("_plan-layer", "prod", "LAYER=workspace", "TARGET_ENV=prod",
                  f"LAYER_ENV_DIR={repo.prod}", root_runner=runner,
                  environ_extra={"WORKSPACE_SHOW_JSON": str(shown)})
    assert result.returncode == 0, result.stdout + result.stderr
    assert "# visible change" in result.stdout
    assert "No changes" not in result.stdout
    assert "Saved the plan to:" not in result.stdout


@pytest.mark.parametrize("fail_after_write", [False, True])
def test_workspace_plan_layer_uses_private_external_temp_plan_and_cleans_it_up(tmp_path, repo, fail_after_write):
    make = Make(tmp_path, repo)
    (repo.prod / "agents").mkdir()
    (repo.prod / "agents" / "Sales.auto.tfvars").write_text(
        'genie_space_id = ""\nacl_groups = ["analysts"]\n'
        'uc_tables = ["prod_cat.sales.customers"]\nsql_warehouse_id = "wh"\n')
    (repo.prod / "abac.auto.tfvars").write_text(EMPTY_ABAC)
    runner, shown = _workspace_plan_runner(tmp_path, {"resource_changes": [], "output_changes": {}})
    repo_local_tmp = repo.root / "tmp"
    repo_local_tmp.mkdir()
    probe = tmp_path / "workspace-plan-probe.jsonl"
    extra = {
        "WORKSPACE_SHOW_JSON": str(shown),
        "WORKSPACE_PLAN_PROBE": str(probe),
        "TMPDIR": str(repo_local_tmp),
    }
    if fail_after_write:
        extra["WORKSPACE_PLAN_FAIL_AFTER_WRITE"] = "1"
    result = make("_plan-layer", "prod", "LAYER=workspace", "TARGET_ENV=prod",
                  f"LAYER_ENV_DIR={repo.prod}", root_runner=runner, environ_extra=extra)
    assert (result.returncode != 0) is fail_after_write, result.stdout + result.stderr
    records = [json.loads(line) for line in probe.read_text().splitlines()]
    assert len(records) == 1
    plan = Path(records[0]["path"])
    assert records[0]["mode"] == 0o600
    assert records[0]["dir_mode"] == 0o700
    assert not plan.is_relative_to(repo.root)
    assert not plan.exists()
    assert not plan.parent.exists()


def test_release_plan_roots_marks_only_the_stale_widening_output_as_no_workspace_change():
    recipe = (ROOT / "shared" / "Makefile.shared").read_text().split("_release-plan-roots:", 1)[1].split(
        "# make release ENV=", 1)[0]
    assert "workspace-plan-disposition" in recipe
    assert 'if [ "$$disposition" = stale-widening-only ]; then status=0' in recipe


@pytest.fixture
def make(tmp_path, repo):
    return Make(tmp_path, repo)


def _no_lock(repo: Repo, env: str) -> bool:
    return not (repo.cloud / "envs" / env / "generated" / ".governance.lock").exists()


# -- plain release in a deterministic env ---------------------------------------------

@pytest.mark.parametrize("cloud", ["aws", "azure"])
def test_plain_release_in_a_deterministic_env_refuses_with_a_pointer_to_release_plan(tmp_path, repo, cloud):
    result = Make(tmp_path, repo, cloud)("release", "prod", stub_make=False)
    assert result.returncode != 0
    assert "has no current release manifest. Run make release-plan ENV=prod" in result.stderr
    assert "MANIFEST=<path> names one explicitly" in result.stderr
    assert _no_lock(repo, "prod")
    assert not rg.release_receipts(repo.cloud, "prod")


def test_release_hands_a_deterministic_env_to_the_manifest_release(make, repo):
    result = make("release", "prod", "MANIFEST=/m/manifest.json")
    assert result.returncode == 0, result.stderr
    assert make.calls() == [["--no-print-directory", "_release-manifest", "ENV=prod",
                             f"ENV_DIR={repo.prod}", "MANIFEST=/m/manifest.json", "APPROVAL="]]


def test_legacy_release_is_unchanged(make, repo):
    (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    result = make("release", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    names = make.names()
    assert "_release-manifest" not in names
    # The classification check is stubbed below make now, so it is recorded too.
    assert names[:5] == ["classification", "_verify-access-keys-readonly", "derive-assignments",
                         "validate-generated", "coverage-gate"]
    assert not rg.release_receipts(repo.cloud, "prod")


# -- release-plan -----------------------------------------------------------------------

def test_release_plan_refuses_a_legacy_env(make, repo):
    (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    result = make("release-plan", "prod")
    assert result.returncode != 0 and "not in deterministic governance mode" in result.stderr
    assert make.calls() == []


def test_release_plan_refuses_an_unrehearsed_commit_before_locking_or_running_anything(make, repo):
    result = make("release-plan", "prod")
    assert result.returncode != 0
    assert "no passing rehearsal of" in result.stderr
    assert make.calls() == [] and _no_lock(repo, "prod")


def test_release_plan_refuses_a_dirty_checkout(make, repo):
    assert make("rehearse", "dev").returncode == 0
    (repo.prod / "env.auto.tfvars").write_text(_legacy(PROD_ENV + "# local edit\n"))
    make.reset()
    result = make("release-plan", "prod")
    assert result.returncode != 0 and "checkout is not clean" in result.stderr and make.calls() == []


def test_release_plan_writes_one_manifest_under_the_lock(make, repo):
    assert make("rehearse", "dev").returncode == 0
    make.reset()
    result = make("release-plan", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    names = make.names()
    # The live checks run before the lock; everything after them runs under it.
    assert names == ["inventory", "classification", "derive-assignments", "validate-generated", "coverage-gate",
                     "promote", "verify-access-keys", "audit-rulebook", "reports", "_release-plan-roots",
                     "live"], names
    manifest = Path(result.stdout.split("make release ENV=prod MANIFEST=")[-1].strip())
    data = json.loads(manifest.read_text())
    assert data["commit"] == repo.head() and data["live_snapshot"] == "live-1" and data["final"] is True
    assert "    make release ENV=prod\n" in result.stdout and rg.current_manifest(repo.prod, "prod") == manifest
    assert data["provenance"]["source_env"] == "dev" and data["reports"] == {"ok": True}
    assert _no_lock(repo, "prod")


def test_release_plan_refused_by_the_reports_writes_no_manifest(make, repo):
    assert make("rehearse", "dev").returncode == 0
    make.exit_code("reports", 1)
    result = make("release-plan", "prod")
    assert result.returncode != 0 and "reader or weakening check" in result.stderr
    assert not list(rg.manifests_dir(repo.cloud, "prod").glob("*/manifest.json"))
    assert not list(rg.manifests_dir(repo.cloud, "prod").glob(".pending-*"))


REFUSED_REPORTS = r'''#!{python}
import json, sys
from pathlib import Path
sys.path.insert(0, {shared!r})
from scripts import release_gate as rg
with open({log!r}, "a") as log:
    log.write(json.dumps(["reports"] + sys.argv[1:]) + "\n")
args = sys.argv[1:]
report = json.loads({report!r})
(Path(args[args.index("--plan-dir") + 1]) / "reports.json").write_text(json.dumps(report))
rg.print_reports(report)
raise SystemExit(1)
'''

STALE_ACK = "prod:reader:prod_cat.sch.t:owner"
UNACKED_READER = {"ack_key": "prod:reader:prod_cat.sch.t:admin", "consequence": "admin reads prod_cat.sch.t"}


def refused_report(*, stale: bool, unacked: bool) -> dict:
    """A refused reader/weakening report: stale ack.txt entries, an unacknowledged reader, or both."""
    return {"ok": False, "unmatched_acknowledgements": [STALE_ACK] if stale else [],
            "weakening": {"acknowledged": [], "unacknowledged": []},
            "readers": {"tables": ["prod_cat.sch.t"],
                        "checks": [{"acknowledged": [], "unacknowledged": [UNACKED_READER] if unacked else []}]},
            "revocations": {"acknowledged": [], "unacknowledged": []}, "first_release_refused": []}


def refused_reports_stub(make: "Make", *, stale: bool, unacked: bool) -> dict[str, str]:
    path = make._write("refused-reports", REFUSED_REPORTS.format(
        python=sys.executable, shared=str(ROOT / "shared"), log=str(make.log),
        report=json.dumps(refused_report(stale=stale, unacked=unacked))))
    return {"release_gate.py reports": str(path)}


FIRST_RELEASE_NOTE = ("owner and reader acknowledgements cover only a table's first release, so they go stale "
                      "once it is released")
# {ack} is $(_SETUP_ENV_REL)/ack.txt: ENV_DIR relative to the cloud root, as the caller passed it.
RELEASE_PLAN_REFUSAL = {
    "stale-only": ("release-plan: refused by the reader or weakening check (above); remove the stale lines listed "
                   "above (ack.txt entry matches nothing) from {ack}, commit and merge that in a PR, "
                   "then re-run; " + FIRST_RELEASE_NOTE + ". No manifest was written."),
    "unacked-only": ("release-plan: refused by the reader or weakening check (above); add the reviewed "
                     "acknowledgements to {ack} in a PR, or fix the config. No manifest was written."),
    "mixed": ("release-plan: refused by the reader or weakening check (above); add the reviewed acknowledgements "
              "for the unacknowledged lines above to {ack} and remove the stale lines listed above "
              "(ack.txt entry matches nothing) from it, commit and merge that in a PR, then re-run; "
              + FIRST_RELEASE_NOTE + ". No manifest was written."),
}
REFUSAL_CASES = [("stale-only", True, False), ("unacked-only", False, True), ("mixed", True, True)]


@pytest.mark.parametrize("case,stale,unacked", REFUSAL_CASES, ids=[c[0] for c in REFUSAL_CASES])
def test_release_plan_refusal_says_to_remove_stale_acks_and_add_unacknowledged_ones(make, repo, case, stale,
                                                                                   unacked):
    ack = repo.prod / "ack.txt"
    before = ack.read_bytes() if ack.exists() else None
    assert make("rehearse", "dev").returncode == 0
    make.reset()
    result = make("release-plan", "prod", stubs=refused_reports_stub(make, stale=stale, unacked=unacked))
    assert result.returncode == 2, result.stdout + result.stderr  # make's code for a failed recipe, as before
    assert RELEASE_PLAN_REFUSAL[case].format(ack=repo.cloud / "envs" / "prod" / "ack.txt") + "\n" in result.stderr
    assert (f"ERROR: ack.txt entry matches nothing (stale): {STALE_ACK}" in result.stderr) is stale
    assert (f"ERROR: unacknowledged reader {UNACKED_READER['ack_key']}" in result.stderr) is unacked
    assert make.names()[-1] == "reports"  # nothing is planned or recorded after the refusal
    assert not list(rg.manifests_dir(repo.cloud, "prod").glob("*/manifest.json"))
    assert not list(rg.manifests_dir(repo.cloud, "prod").glob(".pending-*"))
    assert (ack.read_bytes() if ack.exists() else None) == before and _no_lock(repo, "prod")


def test_first_prod_release_with_account_only_generated_tiers_needs_only_owner_acks(make, repo):
    _write_shape(repo.dev)
    _shape_generated_groups(repo.dev)
    for path in (repo.dev / "env.auto.tfvars", repo.dev / "generated" / "abac.auto.tfvars"):
        path.write_text(path.read_text().replace("prod_cat", "dev_cat"))
    _write_shape(repo.prod)
    _shape_generated_groups(repo.prod)
    with (repo.prod / "env.auto.tfvars").open("a") as handle:
        handle.write('promote_from = "dev"\ncatalog_map = { "dev_cat" = "prod_cat" }\n')
    (repo.prod / "ack.txt").write_text("".join(
        f"prod:reader:{table}:{SHAPE_OWNER}\n" for table in SHAPE_TABLES))
    repo.git("add", "-A")
    repo.git("commit", "-m", "first release shape")
    repo.git("push", "-q", "origin", "main")

    capture = make.tmp / "first-release-report.json"
    reports = make._write("first-release-reports", FIRST_RELEASE_REPORTS.format(
        python=sys.executable, shared=str(ROOT / "shared"), tables=SHAPE_TABLES, tiers=SHAPE_TIERS,
        owner=SHAPE_OWNER, deployer=SHAPE_DEPLOYER, capture=str(capture)))
    assert make("rehearse", "dev").returncode == 0
    make.reset()
    result = make("release-plan", "prod", stubs={"release_gate.py reports": str(reports)})
    assert result.returncode == 0, result.stdout + result.stderr
    report = json.loads(capture.read_text())
    assert report["ok"] and report["first_release_refused"] == []
    assert report["weakening"]["unacknowledged"] == []
    acknowledged = {item["ack_key"] for check in report["readers"]["checks"]
                    for item in check["acknowledged"]}
    assert acknowledged == {f"prod:reader:{table}:{SHAPE_OWNER}" for table in SHAPE_TABLES}


@pytest.mark.parametrize("cloud", ["aws", "azure"])
def test_release_plan_refuses_in_ci(tmp_path, repo, cloud):
    result = Make(tmp_path, repo, cloud)("release-plan", "prod", ci=True)
    assert result.returncode != 0 and "applying targets cannot run in CI" in result.stderr


# -- release-plan reuses the source env's rehearsal --------------------------------------

_PLAN_STEPS = ["inventory", "classification", "derive-assignments", "validate-generated", "coverage-gate",
               "promote", "verify-access-keys", "audit-rulebook", "reports", "_release-plan-roots", "live"]
_APPLYING = {"apply", "_verify-access-gate", "_derive-before-exposure", "apply-governance", "_release-manifest"}


def test_release_plan_on_a_promotion_commit_reuses_the_dev_rehearsal_without_applying(make, repo):
    """No second make rehearse ENV=dev: release-plan writes the reused dev receipt itself."""
    assert make("rehearse", "dev").returncode == 0
    first = rg.passing_receipt(repo.cloud, "dev", repo.head())
    promoted = repo.commit({"aws/envs/prod/generated/masking_functions.sql": "-- promoted\n"},
                           message="Promote the rules to prod")
    make.reset()
    result = make("release-plan", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"reusing dev's passing rehearsal of {first['commit'][:12]} (nothing is applied)" in result.stdout
    # Exactly the release-plan steps: nothing applied dev (or anything else).
    assert make.names() == _PLAN_STEPS and not _APPLYING & set(make.names())
    receipt = rg.passing_receipt(repo.cloud, "dev", promoted)
    assert receipt["applied"] is False and receipt["reused_from"] == first["commit"]
    assert len([r for r in rg.rehearse_receipts(repo.cloud, "dev") if r.get("applied")]) == 1
    manifest = json.loads(rg.current_manifest(repo.prod, "prod").read_text())
    assert manifest["commit"] == promoted and manifest["provenance"]["receipt"] == receipt["_path"]
    assert _no_lock(repo, "dev") and _no_lock(repo, "prod")


def _stg_chain(repo) -> None:
    stg = PROD_ENV.replace('catalog_map = { "dev_cat" = "prod_cat" }', 'catalog_map = { "dev_cat" = "stg_cat" }')
    repo.commit({"aws/envs/stg/env.auto.tfvars": stg, "aws/envs/stg/generated/abac.auto.tfvars": EMPTY_ABAC,
                 "aws/envs/prod/env.auto.tfvars": PROD_ENV.replace('promote_from = "dev"', 'promote_from = "stg"')})


def _foreign_store(repo) -> None:
    receipt = rg.passing_receipt(repo.cloud, "dev", repo.head())
    path = Path(receipt["_path"])
    data = json.loads(path.read_text()) | {"store": "ci-runner-store"}
    path.chmod(0o600)
    path.unlink()
    rg._write_once(path, rg.seal(data))  # a genuine receipt of another store
    repo.commit({"aws/envs/prod/ack.txt": "# none\n"})


@pytest.mark.parametrize(("case", "setup", "why"), [
    ("inputs changed", lambda repo: repo.commit({"aws/envs/dev/env.auto.tfvars": DEV_ENV + "# new\n"}),
     "env inputs of dev changed since its last passing rehearsal"),
    ("code changed", lambda repo: repo.commit({"shared/scripts/code.py": "x = 2\n"}),
     "code inputs of dev changed since its last passing rehearsal"),
    ("dirty tree", lambda repo: (repo.commit({"aws/envs/prod/ack.txt": "# none\n"}),
                                 (repo.root / "aws" / "notes.txt").write_text("untracked\n")),
     "the checkout is not clean"),
    ("rehearsed only in CI", _foreign_store, "written by another store"),
    ("multi-hop", _stg_chain, "envs/stg is itself promoted"),
])
def test_release_plan_refuses_when_the_dev_rehearsal_cannot_be_reused(make, repo, case, setup, why):
    assert make("rehearse", "dev").returncode == 0
    setup(repo)
    before = len(rg.rehearse_receipts(repo.cloud, "dev", any_store=True))
    make.reset()
    result = make("release-plan", "prod")
    assert result.returncode != 0, case
    if case == "dirty tree":
        # Refused up front (release_gate.py clean-check), before the check, the reuse and any lock.
        assert "make release-plan refused: the checkout is not clean:" in result.stderr
        assert "?? aws/notes.txt" in result.stderr and "re-run make release-plan ENV=prod" in result.stderr
        assert "did not reuse" not in result.stderr and make.all_calls() == []
    else:
        assert "release-plan: did not reuse a rehearsal for this commit: " in result.stderr and why in result.stderr
        assert "release-plan refused:" in result.stderr  # then provenance refuses exactly as before
        named = "make promote-to ENV=prod" if case == "multi-hop" else "make rehearse ENV=dev"
        assert named in result.stderr.split("did not reuse")[1].splitlines()[0], result.stderr
    assert make.calls() == [] and len(rg.rehearse_receipts(repo.cloud, "dev", any_store=True)) == before
    assert _no_lock(repo, "dev") and _no_lock(repo, "prod")


def test_release_plan_never_reuses_a_divergent_or_edited_dev_receipt(tmp_path, make, repo):
    """Codex r1: a non-ancestor commit's receipt, and a failed receipt edited to passed."""
    base = repo.head()
    rehearsed = repo.commit({"aws/envs/prod/ack.txt": "# main\n"})
    assert make("rehearse", "dev").returncode == 0
    repo.git("checkout", "-q", "-b", "side", base)
    repo.commit({"aws/envs/prod/ack.txt": "# side\n"}, push=False)
    make.reset()
    result = make("release-plan", "prod")
    assert result.returncode != 0 and f"{rehearsed[:12]} is not an ancestor of" in result.stderr, result.stderr
    assert make.calls() == [] and rg.passing_receipt(repo.cloud, "dev", repo.head()) is None

    repo.git("checkout", "-q", "main")
    failed = repo.commit({"aws/envs/dev/env.auto.tfvars": DEV_ENV + "# new\n"})
    assert Make(tmp_path, repo, fail="coverage-gate")("rehearse", "dev").returncode != 0  # a failed receipt
    path = Path(next(r["_path"] for r in rg.rehearse_receipts(repo.cloud, "dev") if r["commit"] == failed))
    data = json.loads(path.read_text()) | {"result": "passed"}
    data.pop("reason", None)
    path.chmod(0o600)
    path.write_text(json.dumps(data))
    repo.commit({"aws/envs/prod/ack.txt": "# after\n"})
    make.reset()
    result = make("release-plan", "prod")
    assert result.returncode != 0 and "its digest doesn't match its content" in result.stderr, result.stderr
    assert make.calls() == [] and rg.passing_receipt(repo.cloud, "dev", repo.head()) is None


def test_release_plan_refuses_without_any_dev_rehearsal_and_names_the_command(make, repo):
    result = make("release-plan", "prod")
    assert result.returncode != 0
    assert ("did not reuse a rehearsal for this commit: dev has no earlier passing rehearsal to reuse; run make "
            "rehearse ENV=dev on this commit (it applies dev)") in result.stderr
    assert "no passing rehearsal of" in result.stderr and make.calls() == []
    assert not rg.rehearse_receipts(repo.cloud, "dev", any_store=True)


def test_release_plan_waits_for_a_running_dev_rehearse(make, repo):
    assert make("rehearse", "dev").returncode == 0
    repo.commit({"aws/envs/prod/ack.txt": "# none\n"})
    ok, _, _ = environment_lock.acquire(repo.dev, os.getppid(), "rehearse")
    assert ok
    make.reset()
    try:
        result = make("release-plan", "prod")
    finally:
        environment_lock.release_lock(repo.dev, os.getppid())
    assert result.returncode != 0 and "could not lock dev to reuse its rehearsal" in result.stderr
    assert make.calls() == [] and rg.passing_receipt(repo.cloud, "dev", repo.head()) is None
    assert _no_lock(repo, "prod")


# -- account-plan / apply-account -------------------------------------------------------

def _account_planned(make: Make) -> Path:
    result = make("account-plan", "account")
    assert result.returncode == 0, result.stdout + result.stderr
    make.reset()
    return Path(next(line.split(":", 1)[1].strip() for line in result.stdout.splitlines()
                     if "Manifest (immutable):" in line))


def test_account_plan_writes_an_immutable_manifest_from_clean_origin_main(make, repo):
    result = make("account-plan", "account")
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = Path(next(line.split(":", 1)[1].strip() for line in result.stdout.splitlines()
                         if "Manifest (immutable):" in line))
    data = json.loads(manifest.read_text())
    assert data["kind"] == "account-manifest"
    assert data["commit"] == repo.head()
    assert data["plan"]["sha256"] == rg.sha256_bytes(b"account saved plan")
    assert data["plan"]["summary"]["resource_changes"] == {"create": 1}
    assert data["inputs"]
    assert data["tag_sync"] == []
    runner = [c for c in make.calls() if c[0] == "runner"]
    assert runner[0][:6] == ["runner", "account", "account", "plan", "-input=false", "-detailed-exitcode"]
    assert runner[0][6].startswith("-out=") and Path(runner[0][6].split("=", 1)[1]).name == "account.tfplan"
    assert runner[1][:5] == ["runner", "account", "account", "show", "-json"]
    assert Path(runner[1][5]).name == "account.tfplan"
    assert not (manifest.parent / "account.show.json").exists()


def test_plain_account_plan_locks_the_account_env(make, repo):
    result = make("account-plan", "dev")  # the public command's default workspace env
    assert result.returncode == 0, result.stdout + result.stderr
    assert "environment lock acquired (account, account-plan)" in result.stdout
    assert "environment lock acquired (dev, account-plan)" not in result.stdout


def test_account_plan_refuses_under_apply_account_lock_and_keeps_pending_plan(make, repo):
    manifest = _account_planned(make)
    plan = manifest.parent / "account.tfplan"
    account = repo.cloud / "envs" / "account"
    ok, message, _nonce = environment_lock.acquire(account, os.getpid(), "apply-account")
    assert ok, message
    try:
        result = make("account-plan", "dev")
    finally:
        environment_lock.release_lock(account, os.getpid())
    assert result.returncode != 0
    assert "account is locked" in result.stderr and "held by make apply-account" in result.stderr
    assert plan.is_file()
    assert not [call for call in make.calls() if call[:4] == ["runner", "account", "account", "plan"]]


def test_real_layer_runner_keeps_account_plan_show_json_clean(tmp_path, repo):
    """The real wrapper's diagnostics must not corrupt account-plan's JSON input."""
    secret = "regression-client-secret-must-not-persist"
    terraform = tmp_path / "terraform"
    terraform.write_text(f'''#!/usr/bin/env python3
import json, pathlib, sys
args = sys.argv[1:]
if args[:1] == ["plan"]:
    out = next(a.split("=", 1)[1] for a in args if a.startswith("-out="))
    pathlib.Path(out).write_text({secret!r})
    sys.exit(2)
if args[:2] == ["show", "-json"]:
    print(json.dumps({{"variables": {{"databricks_client_secret": {{"value": {secret!r}}}}},
                      "resource_changes": [{{"change": {{"actions": ["create"]}}}}]}}))
''')
    terraform.chmod(0o755)
    make = Make(tmp_path, repo)
    checkout_account = ROOT / "aws/envs/account"
    existed = checkout_account.exists()
    result = make("account-plan", "account", root_runner=ROOT / "shared/scripts/terraform_layer.sh",
                  environ_extra={"PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"})
    assert checkout_account.exists() is existed
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = Path(next(line.split(":", 1)[1].strip() for line in result.stdout.splitlines()
                         if "Manifest (immutable):" in line))
    assert json.loads((manifest.parent / "account.summary.json").read_text())["resource_changes"] == {"create": 1}
    assert "+ terraform show -json" in result.stderr
    assert "+ terraform" not in result.stdout
    assert secret not in "".join(p.read_text(errors="ignore") for p in manifest.parent.iterdir()
                                 if p.name != "account.tfplan")


def test_account_plan_and_apply_account_use_the_same_overridden_account_env_dir(tmp_path, repo):
    """ACCOUNT_ENV_DIR (here the tmp checkout's envs/account, not this checkout's
    CLOUD_ROOT/envs/account) is where account-plan plans and writes its manifest,
    and where apply-account selects that manifest and applies its plan."""
    calls = tmp_path / "terraform.jsonl"
    terraform = tmp_path / "terraform"
    terraform.write_text(f'''#!/usr/bin/env python3
import json, os, pathlib, sys
args = sys.argv[1:]
with open({str(calls)!r}, "a") as log:
    log.write(json.dumps({{"args": args, "layer_env_dir": os.environ.get("LAYER_ENV_DIR")}}) + "\\n")
if args[:1] == ["plan"]:
    pathlib.Path(next(a.split("=", 1)[1] for a in args if a.startswith("-out="))).write_text("saved plan")
    sys.exit(2)
if args[:2] == ["show", "-json"]:
    print(json.dumps({{"resource_changes": [{{"change": {{"actions": ["create"]}}}}]}}))
''')
    terraform.chmod(0o755)
    override = repo.cloud / "envs" / "account"
    checkout_account = ROOT / "aws/envs/account"
    existed = checkout_account.exists()
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    runner = ROOT / "shared/scripts/terraform_layer.sh"
    path = {"PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"}
    planned = make("account-plan", "account", root_runner=runner, environ_extra=path)
    assert planned.returncode == 0, planned.stdout + planned.stderr
    manifest = Path(next(line.split(":", 1)[1].strip() for line in planned.stdout.splitlines()
                         if "Manifest (immutable):" in line))
    assert manifest.is_relative_to(rg.env_state(repo.cloud, "account"))
    applied = make("apply-account", "account", root_runner=runner, environ_extra=path)
    assert applied.returncode == 0, applied.stdout + applied.stderr
    assert f"Selected account manifest {manifest.parent.name} " in applied.stderr
    assert rg.account_receipts(repo.cloud, "account")[-1]["manifest"]["path"] == str(manifest)
    runs = [json.loads(line) for line in calls.read_text().splitlines()]
    commands = [run["args"][0] for run in runs if run["args"][0] != "init"]
    assert commands == ["plan", "show", "apply"]
    assert {run["layer_env_dir"] for run in runs} == {str(override)}
    plan = next(run["args"] for run in runs if run["args"][0] == "plan")
    assert f"-var-file={override / 'env.auto.tfvars'}" in plan
    assert checkout_account.exists() is existed


def test_apply_account_deletes_the_secret_bearing_saved_plan(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    plan = manifest.parent / "account.tfplan"
    os.chmod(plan, 0o600)
    plan.write_text("persisted-client-secret")
    data = json.loads(manifest.read_text())
    os.chmod(manifest, 0o600)
    data["plan"]["sha256"] = rg.sha256_file(plan)
    manifest.write_text(json.dumps(data))
    os.chmod(manifest, 0o400)
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode == 0, result.stdout + result.stderr
    assert rg.account_receipts(repo.cloud, "account")
    assert not plan.exists()
    assert "persisted-client-secret" not in "".join(
        p.read_text(errors="ignore") for p in rg.env_state(repo.cloud, "account").rglob("*") if p.is_file())


def test_apply_account_records_success_when_saved_plan_deletion_fails(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    plan = manifest.parent / "account.tfplan"
    bin_dir = tmp_path / "delete-fail-bin"
    bin_dir.mkdir()
    rm = bin_dir / "rm"
    rm.write_text(f'''#!/bin/sh
if [ "$#" -eq 2 ] && [ "$1" = -f ] && [ "$2" = {shlex.quote(str(plan))} ]; then
  exit 1
fi
exec /bin/rm "$@"
''')
    rm.chmod(0o755)
    result = make("apply-account", "account", f"MANIFEST={manifest}",
                  environ_extra={"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"})
    assert result.returncode == 0, result.stdout + result.stderr
    assert rg.account_receipts(repo.cloud, "account")
    assert plan.exists()
    assert str(plan) in result.stderr
    assert "contains credentials" in result.stderr and "delete it" in result.stderr


def test_apply_account_keeps_saved_plan_when_receipt_write_fails(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    plan = manifest.parent / "account.tfplan"
    receipt_dir = rg.env_state(repo.cloud, "account") / "receipts" / "account"
    receipt_dir.parent.mkdir(parents=True, exist_ok=True)
    receipt_dir.write_text("blocks the receipt directory")
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode != 0
    assert plan.exists()
    assert not rg.account_receipts(repo.cloud, "account")


def test_account_plan_refuses_dirty_checkout_before_planning(make, repo):
    (repo.cloud / "envs" / "account" / "env.auto.tfvars").write_text(_legacy("manage_groups = false\n# local\n"))
    result = make("account-plan", "account")
    assert result.returncode != 0 and "checkout is not clean" in result.stderr
    assert not [c for c in make.calls() if c[0] == "runner"]


def test_account_plan_refuses_when_head_is_not_origin_main(make, repo):
    repo.commit({"aws/envs/account/env.auto.tfvars": "manage_groups = false\n# local\n"}, push=False)
    result = make("account-plan", "account")
    assert result.returncode != 0 and "not exactly origin/main" in result.stderr
    assert not [c for c in make.calls() if c[0] == "runner"]


def test_apply_account_refuses_without_any_manifest(make, repo):
    result = make("apply-account", "account")
    assert result.returncode != 0
    assert "no unreceipted account manifest for HEAD" in result.stderr
    assert not [c for c in make.calls() if c[0] == "runner"]


def _decline(make: Make, manifest: Path, digest: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(Path(rg.__file__)), "account-manifest-decline",
                           "--env-dir", str(make.repo.cloud / "envs" / "account"), "--env", "account",
                           "--manifest", str(manifest), "--expect-digest", digest or rg.sha256_file(manifest),
                           "--via", "rehearse"], text=True, capture_output=True, env=os.environ | make.repo.env)


def test_a_declined_account_manifest_is_refused_by_apply_account_even_by_name(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    result = _decline(make, manifest)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == f"Declined: {manifest.parent / rg.ACCOUNT_DECLINED}"
    assert not (manifest.parent / "account.tfplan").exists() and manifest.is_file()
    assert not environment_lock.lock_path(repo.cloud / "envs" / "account").exists()
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode != 0
    assert "the manifest was declined at its y/N (" in result.stderr and "Run make account-plan again" in result.stderr
    result = make("apply-account", "account")
    assert result.returncode != 0 and "no unreceipted account manifest for HEAD" in result.stderr
    assert not [c for c in make.calls() if c[0] == "runner" and c[3:4] == ["apply-plan"]]
    assert not rg.account_receipts(repo.cloud, "account")


def test_a_declined_record_alone_still_refuses_apply_account(tmp_path, repo):
    # Even with the saved plan back (say its delete failed), a valid record refuses the manifest.
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    plan = manifest.parent / "account.tfplan"
    saved = plan.read_bytes()
    assert _decline(make, manifest).returncode == 0
    plan.write_bytes(saved)
    os.chmod(plan, 0o400)
    record = manifest.parent / rg.ACCOUNT_DECLINED
    assert oct(record.stat().st_mode & 0o777) == "0o600"
    assert set(json.loads(record.read_text())) == rg.ACCOUNT_DECLINED_KEYS
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode != 0 and "the manifest was declined at its y/N (" in result.stderr
    result = make("apply-account", "account")
    assert result.returncode != 0 and "no unreceipted account manifest for HEAD" in result.stderr
    assert not rg.account_receipts(repo.cloud, "account")


def test_apply_account_ignores_a_decline_record_that_does_not_count(tmp_path, repo):
    # A forged or broken declined.json never blocks a genuine manifest: apply-account runs as with no record.
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    os.chmod(manifest.parent, 0o700)
    (manifest.parent / rg.ACCOUNT_DECLINED).write_text("{}")
    result = make("apply-account", "account")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "decline" not in result.stderr
    assert len([c for c in make.calls() if c[:4] == ["runner", "account", "account", "apply-plan"]]) == 1
    [receipt] = rg.account_receipts(repo.cloud, "account")
    assert receipt["manifest"]["path"] == str(manifest)


def _race_at_lock(monkeypatch, change):
    real = environment_lock.acquire

    def acquire(*args, **kwargs):
        change()  # after any pre-lock check, before the lock is held
        return real(*args, **kwargs)

    monkeypatch.setattr(environment_lock, "acquire", acquire)


def test_a_manifest_changed_between_the_pre_check_and_the_lock_is_never_declined(tmp_path, repo, monkeypatch):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    shown = rg.sha256_file(manifest)

    def change():
        os.chmod(manifest, 0o600)
        data = json.loads(manifest.read_text())
        manifest.write_text(json.dumps(data | {"host": "elsewhere"}))

    _race_at_lock(monkeypatch, change)
    with pytest.raises(rg.Refused, match="changed after it was shown; its decline was not recorded"):
        rg.account_manifest_decline(repo.cloud / "envs" / "account", "account", manifest, shown, via="rehearse")
    assert not (manifest.parent / rg.ACCOUNT_DECLINED).exists()
    assert rg.account_manifest_declined(manifest) is None
    assert (manifest.parent / "account.tfplan").is_file()


def test_a_manifest_applied_between_the_pre_check_and_the_lock_is_never_declined(tmp_path, repo, monkeypatch):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    manifest_id = json.loads(manifest.read_text())["id"]

    def apply():
        path = rg.env_state(repo.cloud, "account") / "receipts" / "account" / "r.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"kind": "account", "version": rg.VERSION, "commit": repo.head(),
                                    "manifest": {"id": manifest_id}, "created_at": rg._now()}))

    _race_at_lock(monkeypatch, apply)
    with pytest.raises(rg.Refused, match="already has an account receipt; its decline was not recorded"):
        rg.account_manifest_decline(repo.cloud / "envs" / "account", "account", manifest,
                                    rg.sha256_file(manifest), via="rehearse")
    assert not (manifest.parent / rg.ACCOUNT_DECLINED).exists()


def test_a_decline_replaces_a_symlinked_record_without_writing_its_target(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    target = tmp_path / "target.json"
    target.write_text("keep\n")
    os.chmod(manifest.parent, 0o700)
    (manifest.parent / rg.ACCOUNT_DECLINED).symlink_to(target)
    assert rg.account_manifest_decline_state(manifest, json.loads(manifest.read_text()))[0] == "invalid"
    assert _decline(make, manifest).returncode == 0
    record = manifest.parent / rg.ACCOUNT_DECLINED
    assert not record.is_symlink() and target.read_text() == "keep\n"
    assert rg.account_manifest_declined(manifest) is not None
    assert not list(manifest.parent.glob(".declined.json.*"))


def test_account_manifest_decline_refuses_a_changed_manifest_a_used_one_and_a_held_lock(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    result = _decline(make, manifest, digest="0" * 64)
    assert result.returncode != 0 and "changed after it was shown; its decline was not recorded" in result.stderr
    account_dir = repo.cloud / "envs" / "account"
    ok, message, _ = environment_lock.acquire(account_dir, 1, "apply-account")
    assert ok, message
    try:
        result = _decline(make, manifest)
    finally:
        environment_lock.lock_path(account_dir).unlink()
    assert result.returncode != 0 and "was not recorded" in result.stderr and "held by make apply-account" in result.stderr
    assert not (manifest.parent / rg.ACCOUNT_DECLINED).exists() and (manifest.parent / "account.tfplan").is_file()
    applied = make("apply-account", "account")
    assert applied.returncode == 0, applied.stdout + applied.stderr
    result = _decline(make, manifest)
    assert result.returncode != 0 and "already has an account receipt" in result.stderr


def test_apply_account_refuses_in_ci(make, repo):
    result = make("apply-account", "account", "MANIFEST=/m/manifest.json", ci=True)
    assert result.returncode != 0 and "applying targets cannot run in CI" in result.stderr
    assert make.calls() == []


def test_apply_account_applies_only_the_saved_plan_under_the_account_lock_and_writes_receipt(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    result = make("apply-account", "account")
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"Selected account manifest" in result.stderr
    calls = make.calls()
    apply_calls = [c for c in calls if c[:4] == ["runner", "account", "account", "apply-plan"]]
    assert len(apply_calls) == 1
    applied_plan = Path(apply_calls[0][4])
    assert applied_plan.name == "account.tfplan" and applied_plan.parent != manifest.parent
    assert not applied_plan.exists()
    assert not [c for c in calls if c[0] == "runner" and c[3:4] in (["apply"], ["plan"])]
    receipts = rg.account_receipts(repo.cloud, "account")
    assert receipts and receipts[-1]["commit"] == repo.head()
    assert receipts[-1]["manifest"]["path"] == str(manifest)


def test_apply_account_explicit_manifest_override_still_works(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Selected account manifest" in result.stdout


@pytest.mark.parametrize("drift", ["commit", "not-origin-main", "origin-moved-ahead", "dirty", "serial", "plan", "manifest", "inputs"])
def test_apply_account_refuses_a_stale_or_tampered_manifest_and_applies_nothing(tmp_path, repo, drift):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    manifest = _account_planned(make)
    if drift == "commit":
        repo.commit({"aws/envs/account/env.auto.tfvars": "manage_groups = false\n# later\n"})
    elif drift == "not-origin-main":
        repo.commit({"aws/envs/account/env.auto.tfvars": "manage_groups = false\n# local\n"}, push=False)
    elif drift == "origin-moved-ahead":
        other = tmp_path / "other"
        subprocess.run(["git", "clone", "-q", str(repo.origin), str(other)], check=True, env=os.environ | repo.env)
        (other / "aws" / "envs" / "prod" / "ack.txt").write_text("# newer\n")
        for args in (("add", "-A"), ("commit", "-q", "-m", "newer"), ("push", "-q", "origin", "main")):
            subprocess.run(["git", "-C", str(other), *args], check=True, env=os.environ | repo.env)
    elif drift == "dirty":
        (repo.cloud / "envs" / "account" / "env.auto.tfvars").write_text(_legacy("manage_groups = false\n# local\n"))
    elif drift == "serial":
        state = rg.root_state_paths(repo.cloud / "envs" / "account")["account"]
        state.parent.mkdir(parents=True, exist_ok=True)
        state.write_text(json.dumps({"version": 4, "serial": 3, "lineage": "A"}))
    elif drift == "plan":
        plan = manifest.parent / "account.tfplan"
        os.chmod(plan, 0o644)
        plan.write_bytes(b"tampered")
    elif drift == "manifest":
        os.chmod(manifest, 0o644)
        data = json.loads(manifest.read_text())
        data["plan"]["file"] = "other.tfplan"
        manifest.write_text(json.dumps(data))
    else:
        (repo.cloud / "envs" / "account" / "abac.auto.tfvars").write_text("tag_policies = []\n")
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode != 0
    assert "Run make account-plan again" in result.stderr
    assert not [c for c in make.calls() if c[0] == "runner" and c[3:4] == ["apply-plan"]]
    assert not rg.account_receipts(repo.cloud, "account")


def test_apply_account_refuses_when_the_real_auth_endpoint_changes_after_plan(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    auth = repo.cloud / "envs" / "account" / "auth.auto.tfvars"
    auth.write_text('databricks_account_host = "https://accounts.cloud.databricks.com"\n'
                    'databricks_account_id = "acc-123"\n'
                    'databricks_workspace_host = "https://workspace.one.example"\n'
                    'databricks_client_id = "client"\n'
                    'databricks_client_secret = "secret-not-hashed"\n')
    manifest = _account_planned(make)
    auth.write_text(auth.read_text().replace("workspace.one.example", "workspace.two.example"))
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode != 0
    assert "account input file hashes changed" in result.stderr
    assert not [c for c in make.calls() if c[:4] == ["runner", "account", "account", "apply-plan"]]
    assert not rg.account_receipts(repo.cloud, "account")


def test_apply_account_pins_the_setup_layout_symlinked_auth_endpoint(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    account_auth = repo.cloud / "envs" / "account" / "auth.auto.tfvars"
    workspace_auth = repo.cloud / "envs" / "dev" / "auth.auto.tfvars"
    workspace_auth.write_text('databricks_account_id = "acc-123"\n'
                              'databricks_workspace_host = "https://workspace.one.example"\n'
                              'databricks_client_id = "client"\n'
                              'databricks_client_secret = "secret-not-hashed"\n')
    account_auth.unlink(missing_ok=True)
    account_auth.symlink_to("../dev/auth.auto.tfvars")
    manifest = _account_planned(make)
    inputs = json.loads(manifest.read_text())["inputs"]
    assert any(item["path"].startswith("auth.auto.tfvars#databricks_") for item in inputs)
    workspace_auth.write_text(workspace_auth.read_text().replace("workspace.one.example", "workspace.two.example"))
    result = make("apply-account", "account", f"MANIFEST={manifest}")
    assert result.returncode != 0
    assert "account input file hashes changed" in result.stderr
    assert not [c for c in make.calls() if c[:4] == ["runner", "account", "account", "apply-plan"]]
    assert not rg.account_receipts(repo.cloud, "account")


def test_apply_account_selects_the_newest_manifest_after_the_older_plan_was_dropped(make, repo):
    first = _account_planned(make)
    second = _account_planned(make)
    assert rg.select_account_manifest(repo.cloud / "envs" / "account", "account") == second
    assert not (first.parent / "account.tfplan").exists()


def test_apply_account_explicitly_refuses_a_superseded_account_manifest(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    first = _account_planned(make)
    second = _account_planned(make)
    result = make("apply-account", "account", f"MANIFEST={first}")
    assert result.returncode != 0
    assert f"superseded by a newer account-plan ({second})" in result.stderr
    assert "changed or is missing" not in result.stderr


def test_apply_account_refuses_superseded_manifest_when_failed_delete_kept_its_plan(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_apply-account-locked",))
    first = _account_planned(make)
    old_plan = first.parent / "account.tfplan"
    os.chmod(first.parent, 0o500)
    try:
        second_result = make("account-plan", "account")
    finally:
        os.chmod(first.parent, 0o700)
    assert second_result.returncode == 0, second_result.stdout + second_result.stderr
    second = Path(next(line.split(":", 1)[1].strip() for line in second_result.stdout.splitlines()
                       if "Manifest (immutable):" in line))
    assert old_plan.is_file() and "contains credentials" in second_result.stderr

    make.reset()
    ambiguous = make("apply-account", "account")
    assert ambiguous.returncode != 0
    assert "multiple unreceipted account manifests" in ambiguous.stderr
    assert first.parent.name in ambiguous.stderr and second.parent.name in ambiguous.stderr

    make.reset()
    explicit = make("apply-account", "account", f"MANIFEST={first}")
    assert explicit.returncode != 0
    assert f"superseded by a newer account-plan ({second})" in explicit.stderr
    assert not rg.account_receipts(repo.cloud, "account")
    assert not [call for call in make.calls() if call[:4] == ["runner", "account", "account", "apply-plan"]]


def test_account_bootstrap_targets_do_not_use_the_account_manifest_flow():
    text = (ROOT / "shared" / "Makefile.shared").read_text()
    bootstrap = text[text.index("\nbootstrap-sp:"):text.index("\n# Set up the Databricks side")]
    pipelines = text[text.index("\nbootstrap-pipelines:"):text.index("\ntest-unit:")]
    assert "apply-account" not in bootstrap + pipelines
    assert "account-plan" not in bootstrap + pipelines


# -- release MANIFEST= ---------------------------------------------------------------

def _planned(make: Make) -> Path:
    assert make("rehearse", "dev").returncode == 0
    result = make("release-plan", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    make.reset()
    return Path(result.stdout.split("make release ENV=prod MANIFEST=")[-1].strip())


def test_release_applies_only_the_saved_plans_then_verifies_and_writes_a_receipt(make, repo):
    manifest = _planned(make)
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}")
    assert result.returncode == 0, result.stdout + result.stderr
    calls = make.calls()
    staged = [c for c in calls if c[0] == "staged"]
    assert staged and staged[0][1:2] == ["apply-saved"]
    assert staged[0][staged[0].index("--plan-dir") + 1] == str(manifest.parent / "data_access")
    runner = [c for c in calls if c[0] == "runner"]
    assert runner == [["runner", "workspace", "prod", "apply-plan", str(manifest.parent / "workspace.tfplan")]]
    assert not [c for c in calls if c[0] == "runner" and ("plan" in c or "apply" in c)]
    assert "_verify-access-gate" in make.names()
    receipt = rg.last_release(repo.cloud, "prod")
    assert receipt["commit"] == repo.head() and receipt["manifest"]["path"] == str(manifest)
    assert "Release the current manifest" not in result.stdout  # an explicit MANIFEST= is unchanged


def _applied(make: Make) -> list[list[str]]:
    return [c for c in make.calls() if c[0] in ("staged", "runner")]


def test_plain_release_prints_the_current_manifest_then_applies_it(make, repo):
    manifest = _planned(make)
    result = make("_release-manifest", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    out = result.stdout
    summary = out.index("=== Release the current manifest (prod) ===")
    assert f"  Manifest: {manifest}\n" in out and f"  Commit:   {repo.head()} (planned " in out
    assert "    data_access:  saved plan(s) with changes, phase(s) grant" in out
    assert "    workspace:    saved plan with changes" in out
    # The summary comes before anything is applied, and the checks and apply path are today's.
    assert summary < out.index("match.") < out.index("=== Apply saved plan (workspace:prod) ===") \
        < out.index("=== Release complete (prod) ===")
    staged = [c for c in make.calls() if c[0] == "staged"]
    assert staged[0][1:2] == ["apply-saved"]
    assert staged[0][staged[0].index("--plan-dir") + 1] == str(manifest.parent / "data_access")
    assert [c for c in make.calls() if c[0] == "runner"] == [
        ["runner", "workspace", "prod", "apply-plan", str(manifest.parent / "workspace.tfplan")]]
    assert rg.last_release(repo.cloud, "prod")["manifest"]["path"] == str(manifest)


def test_import_only_policy_manifest_summary_says_state_will_be_imported(tmp_path):
    lines = rg.manifest_summary(tmp_path / "manifest.json", {
        "commit": "abc123", "created_at": "now", "host": "builder", "final": False,
        "plans": {"data_access": {"steps": [{
            "phase": "import-adopted-treatment-tags", "kind": "import-treatment-tags",
            "imports": {"cat.sch.t.email": "email_partial__string__12345678"},
        }]}, "workspace": {"changes": False}},
    })

    assert "    data_access:  import 1 verified live gr_treatment assignment(s) into state" in lines
    assert not any("data_access:  no changes" in line for line in lines)


def test_plain_release_through_the_release_target_uses_the_current_manifest(tmp_path, repo):
    make = Make(tmp_path, repo, passthrough=("_release-manifest",))
    manifest = _planned(make)
    result = make("release", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"  Manifest: {manifest}\n" in result.stdout
    assert rg.last_release(repo.cloud, "prod")["manifest"]["path"] == str(manifest)


def _fake_uc(tmp_path: Path, table: str) -> dict[str, str]:
    """test_prod_coverage_gap_fix's fake Databricks SDK, answering ``table``'s DDL and class.* tags."""
    sdk = tmp_path / "sdk" / "databricks" / "sdk"
    (sdk / "service").mkdir(parents=True)
    (sdk.parent / "__init__.py").write_text("")
    (sdk / "__init__.py").write_text(uc.FAKE_SDK)
    (sdk / "config.py").write_text("class Config:\n    def __init__(self, **kwargs): self.__dict__.update(kwargs)\n")
    (sdk / "useragent.py").write_text("")  # else generate_abac pip-upgrades the real SDK
    (sdk / "errors.py").write_text("class NotFound(Exception):\n    pass\n")
    (sdk / "service" / "__init__.py").write_text("")
    (sdk / "service" / "sql.py").write_text(uc.FAKE_SQL)
    live = tmp_path / "uc.json"
    live.write_text(json.dumps({"tables": {table: uc.COLUMNS}, "tags": uc._tags(table.split(".")[0])}))
    return {"PYTHONPATH": str(tmp_path / "sdk"), "FAKE_UC": str(live), "PIP_NO_INDEX": "1"}


def test_plan_between_release_plan_and_release_does_not_stale_the_manifest(tmp_path, repo):
    """S9. The plan really re-derives prod from live tags and re-splits it; only the overlay may change."""
    table = uc.PROD_TABLE
    (repo.prod / "env.auto.tfvars").write_text(_legacy(PROD_ENV + f'uc_tables = ["{table}"]\nsql_warehouse_id = "wh"\n'))
    (repo.prod / "generated" / "abac.auto.tfvars").write_text(
        'groups = { analysts = { description = "A" }, viewers = { description = "V" } }\n' + EMPTY_ABAC)
    sticky_governance.save_governed_tables(repo.prod, [table])  # what promote-to records
    repo.commit({})
    (repo.prod / "auth.auto.tfvars").write_text('databricks_workspace_host = "https://prod.example.invalid"\n'
                                                'databricks_client_id = "c"\ndatabricks_client_secret = "s"\n')

    def committed_generated():  # the ignored .live_refresh.json and .runtime/ are the plan's to write
        return {p.name: p.read_bytes() for p in (repo.prod / "generated").iterdir()
                if p.is_file() and not p.name.startswith(".")}

    committed = committed_generated()
    live = _fake_uc(tmp_path, table)
    # release-plan derives and splits for real too, so its manifest pins what the live tags give.
    make = Make(tmp_path, repo, passthrough=("derive-assignments", "promote"))
    assert make("rehearse", "dev").returncode == 0
    result = make("release-plan", "prod", environ_extra=live)
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = Path(result.stdout.split("make release ENV=prod MANIFEST=")[-1].strip())
    gate = make._write("gate-full", '#!/bin/sh\n[ "$1" = needs-derive ] && echo full\nexit 0\n')
    result = make("plan", "prod", stub_make=False, stubs={"coverage_gate.py": str(gate)}, environ_extra=live)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Derived 2 gr_treatment assignment(s)" in result.stdout
    assert "=== Split generated/ to account + data_access + workspace (prod) ===" in result.stdout
    # The live derive (not the committed, empty assignments) reached the overlay and the split.
    derived = f'entity_name = "{table}.cvv"'
    assert derived in (repo.prod / "generated" / ".runtime" / "abac.auto.tfvars").read_text()
    assert derived in (repo.prod / "data_access" / "abac.auto.tfvars").read_text()
    assert committed_generated() == committed
    assert repo.git("status", "--porcelain") == ""
    make.reset()
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}")
    assert result.returncode == 0, result.stdout + result.stderr
    assert rg.last_release(repo.cloud, "prod")["manifest"]["path"] == str(manifest)


def test_plain_release_without_a_current_manifest_refuses_and_applies_nothing(make, repo):
    result = make("_release-manifest", "prod")
    assert result.returncode != 0
    assert "has no current release manifest. Run make release-plan ENV=prod" in result.stderr
    assert "Release the current manifest" not in result.stdout
    assert _applied(make) == [] and _no_lock(repo, "prod") and not rg.release_receipts(repo.cloud, "prod")


def test_plain_release_refuses_a_current_manifest_that_was_already_released(make, repo):
    manifest = _planned(make)
    assert make("_release-manifest", "prod").returncode == 0
    make.reset()
    for extra in ((), (f"MANIFEST={manifest}",)):
        result = make("_release-manifest", "prod", *extra)
        assert result.returncode != 0
        assert "was already released" in result.stderr and "Run make release-plan ENV=prod" in result.stderr
        assert _applied(make) == [] and _no_lock(repo, "prod")
    assert len(rg.release_receipts(repo.cloud, "prod")) == 1


def test_plain_release_refuses_a_current_phase_manifest_already_applied(make, repo):
    _planned(make)
    make.exit_code("staged", 10)
    assert make("_release-manifest", "prod").returncode == 0
    make.reset()
    result = make("_release-manifest", "prod")
    assert result.returncode != 0 and "was already released" in result.stderr
    assert _applied(make) == []


def test_a_newer_release_plan_supersedes_the_older_manifest(make, repo):
    older = _planned(make)
    time.sleep(1.1)  # manifest ids are per second
    result = make("release-plan", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    newer = Path(result.stdout.split("make release ENV=prod MANIFEST=")[-1].strip())
    assert newer != older
    make.reset()
    result = make("_release-manifest", "prod", f"MANIFEST={older}")
    assert result.returncode != 0
    assert "was superseded by a newer make release-plan" in result.stderr and str(newer) in result.stderr
    assert _applied(make) == [] and _no_lock(repo, "prod")
    result = make("_release-manifest", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"  Manifest: {newer}\n" in result.stdout
    assert rg.last_release(repo.cloud, "prod")["manifest"]["path"] == str(newer)


def test_plain_release_runs_todays_staleness_checks(make, repo):
    _planned(make)
    make.live.write_text("live-2\n")
    result = make("_release-manifest", "prod")
    assert result.returncode != 0
    assert "=== Release the current manifest (prod) ===" in result.stdout
    assert "live Unity Catalog changed" in result.stderr and "Run make release-plan ENV=prod again" in result.stderr
    assert _applied(make) == [] and not rg.release_receipts(repo.cloud, "prod") and _no_lock(repo, "prod")


@pytest.mark.parametrize("drift", ["commit", "serial", "live", "plan"])
def test_release_refuses_a_drifted_manifest_and_applies_nothing(make, repo, drift):
    manifest = _planned(make)
    if drift == "commit":
        repo.commit({"aws/envs/prod/ack.txt": "# later\n"})
    elif drift == "serial":
        state = rg.root_state_paths(repo.prod)["workspace"]
        state.parent.mkdir(parents=True, exist_ok=True)
        state.write_text(json.dumps({"version": 4, "serial": 3, "lineage": "L"}))
    elif drift == "live":
        make.live.write_text("live-2\n")
    else:
        plan = manifest.parent / "workspace.tfplan"
        os.chmod(plan, 0o644)
        plan.write_bytes(b"other")
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}")
    assert result.returncode != 0
    assert "Run make release-plan ENV=prod again" in result.stderr
    assert not [c for c in make.calls() if c[0] in ("staged", "runner")]
    assert not rg.release_receipts(repo.cloud, "prod") and _no_lock(repo, "prod")


# A derive that prints progress to stdout and stderr, as derive_assignments.py does, and re-reads
# live UC as unchanged (the env's effective config and DDL), or with FAKE_LIVE_DDL when live changed.
_CHATTY_DERIVE = '''
import os, shutil, sys
from pathlib import Path
sys.path.insert(0, {shared!r})
from scripts import runtime_overlay as ro
args = sys.argv[1:]
out, ddl = Path(args[args.index("--out-dir") + 1]), Path(args[args.index("--write-ddl") + 1])
print("Loaded environment from env.auto.tfvars")
print("[SENSITIVITY] prodcat.s.t.ssn -> pii", file=sys.stderr)
print("Derived 9 gr_treatment assignment(s)", flush=True)
for name in ("abac.auto.tfvars", "masking_functions.sql"):
    shutil.copyfile(ro.effective(Path.cwd(), name), out / name)
ddl.write_text(os.environ.get("FAKE_LIVE_DDL") or Path("ddl/_fetched.sql").read_text())
'''

# The real release_gate.py live-snapshot, with only the derive script and the live policy lister swapped.
_LIVE_SNAPSHOT_CLI = '''
import functools, sys
sys.path[:0] = [{shared!r}, {shared!r} + "/scripts"]
from scripts import release_gate as rg
rg.live_policies = lambda env_dir, catalogs: {{}}
rg.live_snapshot = functools.partial(rg.live_snapshot, derive_script={derive!r})
sys.exit(rg.main(["live-snapshot", *sys.argv[1:]]))
'''


def test_release_captures_the_real_rederived_live_snapshot_despite_derive_progress(make, repo):
    """#258: _release-manifest's live="$(live-snapshot --rederive)" must capture only the digest."""
    shared = str(ROOT / "shared")
    derive = make._write("chatty_derive.py", _CHATTY_DERIVE.format(shared=shared))
    cli = make._write("live_snapshot_cli.py", _LIVE_SNAPSHOT_CLI.format(shared=shared, derive=str(derive)))
    real = {"release_gate.py live-snapshot": script_stubs.python_file(cli)}
    ddl = repo.prod / "ddl" / "_fetched.sql"
    ddl.parent.mkdir(exist_ok=True)
    ddl.write_text("CREATE TABLE prodcat.s.t (ssn STRING);\n")
    assert make("rehearse", "dev").returncode == 0
    planned = make("release-plan", "prod", stubs=real)
    assert planned.returncode == 0, planned.stdout + planned.stderr
    manifest = Path(planned.stdout.split("make release ENV=prod MANIFEST=")[-1].strip())
    # release-plan pinned the real digest of what the last derive wrote.
    assert json.loads(manifest.read_text())["live_snapshot"] == rg.snapshot_digest(
        repo.prod / "generated" / "abac.auto.tfvars", repo.prod / "generated" / "masking_functions.sql", ddl, {})
    make.reset()

    changed = make("_release-manifest", "prod", f"MANIFEST={manifest}", stubs=real,
                   environ_extra={"FAKE_LIVE_DDL": "CREATE TABLE prodcat.s.t (ssn INT);\n"})
    assert changed.returncode != 0
    assert "live Unity Catalog changed" in changed.stderr and "Run make release-plan ENV=prod again" in changed.stderr
    assert _applied(make) == [] and not rg.release_receipts(repo.cloud, "prod") and _no_lock(repo, "prod")

    unchanged = make("_release-manifest", "prod", f"MANIFEST={manifest}", stubs=real)
    assert unchanged.returncode == 0, unchanged.stdout + unchanged.stderr
    assert "Derived 9 gr_treatment" in unchanged.stderr  # the derive's progress is kept, on stderr
    assert [c for c in make.calls() if c[0] == "runner"] == [
        ["runner", "workspace", "prod", "apply-plan", str(manifest.parent / "workspace.tfplan")]]
    assert rg.last_release(repo.cloud, "prod")["manifest"]["path"] == str(manifest)


def test_a_phase_manifest_records_the_phase_and_writes_no_release_receipt(make, repo):
    manifest = _planned(make)
    make.exit_code("staged", 10)
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}")
    assert result.returncode == 0, result.stderr
    assert "make release-plan ENV=prod" in result.stdout
    assert not rg.release_receipts(repo.cloud, "prod")
    assert [r["id"] for r in rg.phase_records(repo.cloud, "prod", repo.head())]
    assert not [c for c in make.calls() if c[0] == "runner"]  # the workspace waits for the last phase


CLASSIFICATION_IMPORT = {"kind": "import", "layer": "data_access", "id": "catalogs/cat/config",
                         "address": 'module.data_access.databricks_data_classification_catalog_config.classification["cat"]'}
CLEANUP = {"kind": "cleanup", "layer": "data_access", "entity_type": "tables", "entity_name": "cat.sch.t",
           "tag_key": "sensitivity", "statement": "ALTER TABLE `cat`.`sch`.`t` UNSET TAGS ('sensitivity')",
           "warehouse_id": "wh"}
# What an import-only manifest must never carry: it skips the agent preflight, tag sync and verification.
FORGED = {
    "treatment-cleanup": CLEANUP | {"entity_type": "columns", "entity_name": "cat.sch.t.ssn", "tag_key": "gr_treatment",
                                    "statement": "ALTER TABLE `cat`.`sch`.`t` ALTER COLUMN `ssn` UNSET TAGS ('gr_treatment')"},
    "treatment-cleanup-upper": CLEANUP | {"entity_type": "columns", "entity_name": "cat.sch.t.ssn", "tag_key": "GR_TREATMENT",
                                          "statement": "ALTER TABLE `cat`.`sch`.`t` ALTER COLUMN `ssn` UNSET TAGS ('GR_TREATMENT')"},
    "treatment-tag-import-mixed-case": CLASSIFICATION_IMPORT | {
        "address": 'module.data_access.databricks_entity_tag_assignment.assignments["columns|cat.sch.t.ssn|Gr_Treatment|redact"]',
        "id": "columns,cat.sch.t.ssn,Gr_Treatment"},
    "arbitrary-sql": CLEANUP | {"statement": "GRANT SELECT ON CATALOG cat TO `account users`"},
    "unsupported-address": CLASSIFICATION_IMPORT | {"address": 'module.data_access.databricks_grant.anything["cat"]'},
    "foreign-warehouse": CLEANUP | {"warehouse_id": "someone-elses"},
}


@pytest.mark.parametrize("forged", FORGED, ids=list(FORGED))
def test_release_plan_refuses_a_record_entry_it_never_writes(make, repo, forged):
    make.imports.write_text(json.dumps(CLASSIFICATION_IMPORT) + "\n" + json.dumps(FORGED[forged]) + "\n")
    assert make("rehearse", "dev").returncode == 0
    result = make("release-plan", "prod")
    assert result.returncode != 0
    assert "entry 2:" in result.stderr and "never records" in result.stderr
    assert not rg.manifests_dir(repo.cloud, "prod").exists() or not list(rg.manifests_dir(repo.cloud, "prod").iterdir())


@pytest.mark.parametrize("forged", FORGED, ids=list(FORGED))
def test_an_import_manifest_with_an_entry_release_plan_never_records_is_refused(make, repo, forged):
    """A manifest whose record and hash agree (forged, or written before the check) still runs nothing."""
    make.imports.write_text(json.dumps(CLASSIFICATION_IMPORT) + "\n")
    manifest = _planned(make)
    record = manifest.parent / "imports.jsonl"
    entries = [CLASSIFICATION_IMPORT, FORGED[forged]]
    for path in (record, manifest):
        os.chmod(path, 0o644)
    record.write_text("".join(json.dumps(e) + "\n" for e in entries))
    body = json.loads(manifest.read_text())
    body["imports"] |= {"count": 2, "sha256": rg.sha256_file(record), "entries": entries}
    manifest.write_text(json.dumps(body))
    importer = make._recorder("importer")
    (repo.prod / "data_access").mkdir(exist_ok=True)
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}", f"IMPORT_EXISTING_SCRIPT={importer}")
    assert result.returncode != 0 and "entry 2:" in result.stderr and "never records" in result.stderr
    assert not [c for c in make.calls() if c[0] in ("importer", "staged", "runner")]
    assert not rg.phase_records(repo.cloud, "prod", repo.head())


def test_an_import_manifest_runs_only_its_recorded_imports_under_the_lock(make, repo):
    """release-plan recorded imports instead of running them; release runs exactly those, then stops."""
    make.imports.write_text(json.dumps(CLASSIFICATION_IMPORT) + "\n")
    manifest = _planned(make)
    assert json.loads(manifest.read_text())["imports"]["count"] == 1
    importer = make._recorder("importer")
    (repo.prod / "data_access").mkdir(exist_ok=True)
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}", f"IMPORT_EXISTING_SCRIPT={importer}")
    assert result.returncode == 0, result.stdout + result.stderr
    calls = make.calls()
    assert [c for c in calls if c[0] == "importer"] == [
        ["importer", "--skip-treatment-tags", f"--apply-recorded={manifest.parent / 'imports.jsonl'}"]]
    # Nothing else: no saved plan, no tag-policy sync, no workspace apply, no release receipt.
    assert not [c for c in calls if c[0] in ("staged", "runner")] and "sync-tags" not in make.names()
    assert [r["id"] for r in rg.phase_records(repo.cloud, "prod", repo.head())]
    assert not rg.release_receipts(repo.cloud, "prod") and _no_lock(repo, "prod")
    assert "make release-plan ENV=prod" in result.stdout


def test_an_import_manifest_whose_record_changed_is_refused(make, repo):
    make.imports.write_text(json.dumps(CLASSIFICATION_IMPORT) + "\n")
    manifest = _planned(make)
    record = manifest.parent / "imports.jsonl"
    os.chmod(record, 0o644)
    record.write_text(json.dumps(CLASSIFICATION_IMPORT | {"id": "catalogs/other/config"}) + "\n")
    importer = make._recorder("importer")
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}", f"IMPORT_EXISTING_SCRIPT={importer}")
    assert result.returncode != 0 and "the recorded imports" in result.stderr
    assert not [c for c in make.calls() if c[0] in ("importer", "staged", "runner")]


def test_a_failed_saved_plan_writes_no_release_receipt(make, repo):
    manifest = _planned(make)
    make.exit_code("staged", 1)
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}")
    assert result.returncode != 0 and not rg.release_receipts(repo.cloud, "prod")


# -- maintain --------------------------------------------------------------------------

FAKE_EVIDENCE_SDK = r'''
"""A fake databricks.sdk for make evidence: logs every client and statement, answers no rows."""
import json, os


def _log(entry):
    with open(os.environ["FAKE_SDK_LOG"], "a") as handle:
        handle.write(json.dumps(entry) + "\n")


class _Response:
    statement_id = "s-1"

    class status:
        state = "SUCCEEDED"
        error = None

    class result:
        data_array = []


class _Statements:
    def execute_statement(self, statement, warehouse_id, wait_timeout):
        _log({"warehouse": warehouse_id})
        return _Response()


class _Policies:
    def list_policies(self, *args, **kwargs):
        return iter(())


class WorkspaceClient:
    def __init__(self, config):
        _log({"client": config.host})
        self.statement_execution, self.policies = _Statements(), _Policies()
'''


def _evidence_sdk(tmp_path: Path, repo: Repo) -> dict[str, str]:
    """A fake SDK on PYTHONPATH (no real call is possible) and fake, git-ignored prod credentials."""
    sdk = tmp_path / "evidence-sdk" / "databricks" / "sdk"
    sdk.mkdir(parents=True)
    (sdk.parent / "__init__.py").write_text("")
    (sdk / "__init__.py").write_text(FAKE_EVIDENCE_SDK)
    (sdk / "config.py").write_text("class Config:\n    def __init__(self, **kwargs): self.__dict__.update(kwargs)\n")
    (sdk / "useragent.py").write_text("")
    (repo.prod / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://prod.example"\n'
        'databricks_client_id = "fake-client"\ndatabricks_client_secret = "fake-secret"\n')
    return {"PYTHONPATH": str(tmp_path / "evidence-sdk"), "FAKE_SDK_LOG": str(tmp_path / "sdk.jsonl"),
            "PIP_NO_INDEX": "1"}


def _sdk_calls(tmp_path: Path) -> list[dict]:
    log = tmp_path / "sdk.jsonl"
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def _evidence(repo: Repo) -> dict:
    out = repo.state / "aws" / "prod" / "evidence"
    assert (out.stat().st_mode & 0o777) == 0o700
    assert sorted(p.name for p in out.iterdir()) == ["compliance-evidence-v1.0.json", "compliance-evidence-v1.0.md"]
    assert all((p.stat().st_mode & 0o777) == 0o600 for p in out.iterdir())
    text = (out / "compliance-evidence-v1.0.json").read_text() + (out / "compliance-evidence-v1.0.md").read_text()
    assert "fake-secret" not in text
    return json.loads((out / "compliance-evidence-v1.0.json").read_text())


@pytest.mark.parametrize("old_flag", [None, "1"], ids=["default", "old-integration-var"])
def test_evidence_is_live_by_default_and_maintain_still_runs_after_it(make, repo, monkeypatch, old_flag):
    manifest = _planned(make)
    assert make("_release-manifest", "prod", f"MANIFEST={manifest}").returncode == 0
    monkeypatch.delenv("GENIERAILS_EVIDENCE_INTEGRATION", raising=False)
    environ = _evidence_sdk(make.tmp, repo) | ({"GENIERAILS_EVIDENCE_INTEGRATION": old_flag} if old_flag else {})

    result = make("evidence", "prod", "WAREHOUSE_ID=wh-1", environ_extra=environ)

    assert result.returncode == 0, result.stdout + result.stderr
    assert _sdk_calls(make.tmp)[:1] == [{"client": "https://prod.example"}]
    assert _evidence(repo)["header"]["source"] == "databricks-live"
    assert not (repo.prod / "generated" / "evidence").exists()
    assert repo.git("status", "--porcelain", "--untracked-files=all") == ""
    # The record is invisible to maintain: clean checkout, unchanged digests.
    make.reset()
    result = make("maintain", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "apply-governance" in make.names()


def test_offline_evidence_is_config_only_and_makes_no_live_call(make, repo, monkeypatch):
    environ = _evidence_sdk(make.tmp, repo) | {"GENIERAILS_EVIDENCE_INTEGRATION": "1"}  # OFFLINE=1 wins

    result = make("evidence", "prod", "OFFLINE=1", environ_extra=environ)

    assert result.returncode == 0, result.stdout + result.stderr
    assert _sdk_calls(make.tmp) == []
    assert _evidence(repo)["header"]["source"] == "offline-config"
    assert repo.git("status", "--porcelain", "--untracked-files=all") == ""


def test_evidence_refuses_a_state_dir_inside_the_checkout_and_writes_nothing(make, repo, monkeypatch):
    """Review repro: GENIERAILS_STATE_DIR=<repo>/custom-state make evidence once left untracked evidence."""
    custom = repo.root / "custom-state"
    custom.mkdir()
    monkeypatch.delenv("GENIERAILS_EVIDENCE_INTEGRATION", raising=False)
    result = make("evidence", "prod", "OFFLINE=1", environ_extra={rg.STATE_DIR_ENV: str(custom)})
    assert result.returncode != 0
    assert "not git-ignored" in result.stderr and "No evidence was written" in result.stderr
    assert not list(repo.root.rglob("compliance-evidence-*"))
    assert repo.git("status", "--porcelain", "--untracked-files=all") == ""


def test_maintain_refuses_before_any_release(make, repo):
    result = make("maintain", "prod")
    assert result.returncode != 0 and "no release receipt yet" in result.stderr
    assert make.calls() == [] and _no_lock(repo, "prod")


def test_maintain_runs_only_from_the_released_commit(make, repo):
    manifest = _planned(make)
    assert make("_release-manifest", "prod", f"MANIFEST={manifest}").returncode == 0
    make.reset()
    result = make("maintain", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "apply-governance" in make.names()
    repo.commit({"aws/envs/prod/ack.txt": "# newer, unreleased\n"})
    make.reset()
    result = make("maintain", "prod")
    assert result.returncode != 0 and "but the last release is" in result.stderr and make.calls() == []


def test_legacy_maintain_is_unchanged(make, repo):
    (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    result = make("maintain", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "apply-governance" in make.names()


def test_maintain_verify_key_failure_stops_before_mask_proof_and_apply(make, repo):
    (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    proof = make._recorder("proof")
    result = make(
        "maintain",
        "prod",
        "VERIFY_SPEC=/tmp/verify-spec.json",
        stubs={
            "resolve_env_config.py verify-key": "false",
            "release_helpers.py require-mask-proof": str(proof),
        },
    )
    assert result.returncode != 0, result.stdout + result.stderr
    assert "maintain: could not resolve the verification key" in result.stderr
    assert "proof" not in make.names()
    assert "apply-governance" not in make.names()


# -- rehearse --------------------------------------------------------------------------

def test_rehearse_writes_a_receipt_and_reuses_it_without_reapplying(make, repo):
    result = make("rehearse", "dev")
    assert result.returncode == 0, result.stdout + result.stderr
    assert make.names() == ["_derive-before-exposure", "validate-generated", "coverage-gate", "apply",
                            "_verify-access-gate"]
    first = rg.passing_receipt(repo.cloud, "dev", repo.head())
    assert first and first["applied"] is True and first["targets"]["prod"]["digest"]
    commit = repo.commit({"aws/envs/prod/ack.txt": "# prod-only change\n"})
    make.reset()
    result = make("rehearse", "dev")
    assert result.returncode == 0, result.stdout + result.stderr
    assert make.calls() == [] and "without re-applying" in result.stdout
    assert rg.passing_receipt(repo.cloud, "dev", commit)["reused_from"] == first["commit"]
    assert _no_lock(repo, "dev")


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ((), ["_verify-access-gate", "ENV=dev", "VERIFY_FROM_TFVARS=", "VERIFY_ENV_FILE=", "VERIFY_PRE_GRANT="]),
        (("VERIFY_KEY_COLUMN=customer_id",),
         ["_verify-access-gate", "ENV=dev", "VERIFY_FROM_TFVARS=", "VERIFY_ENV_FILE=", "VERIFY_PRE_GRANT=",
          "VERIFY_KEY_COLUMN=customer_id"]),
    ],
    ids=["autopick", "explicit-key"],
)
def test_deterministic_rehearse_pins_verify_access_arguments(make, extra, expected):
    result = make("rehearse", "dev", *extra)
    assert result.returncode == 0, result.stdout + result.stderr
    assert [call for call in make.calls() if call[:1] == ["_verify-access-gate"]] == [expected]


def test_a_failed_rehearse_step_writes_a_failed_receipt(tmp_path, repo):
    make = Make(tmp_path, repo, fail="coverage-gate")
    result = make("rehearse", "dev")
    assert result.returncode != 0
    receipts = rg.rehearse_receipts(repo.cloud, "dev")
    assert [r["result"] for r in receipts] == ["failed"]
    assert make.names() == ["_derive-before-exposure", "validate-generated", "coverage-gate"]


def test_legacy_rehearse_writes_no_receipt(make, repo):
    (repo.dev / "env.auto.tfvars").write_text(_legacy('genie_space_id = "x"\n'))
    result = make("rehearse", "dev")
    assert result.returncode == 0, result.stdout + result.stderr
    assert not rg.rehearse_receipts(repo.cloud, "dev")


# -- applying runs never rewrite committed files ----------------------------------------

DERIVE_STUB = r'''#!{python}
import sys
from pathlib import Path
args = sys.argv[1:]
open({log!r}, "a").write(" ".join(args) + "\n")
config = Path(args[args.index("--config") + 1])
if "--out-dir" in args:
    config = Path(args[args.index("--out-dir") + 1]) / config.name
config.write_text(config.read_text() + "# derived from live tags\n")
'''


@pytest.mark.parametrize("mode", ["deterministic", "legacy"])
def test_derive_assignments_writes_the_overlay_in_deterministic_envs_only(tmp_path, repo, mode):
    if mode == "legacy":
        (repo.dev / "env.auto.tfvars").write_text(_legacy('genie_space_id = "x"\n'))
        repo.commit({})
    log = tmp_path / "derive.log"
    derive = tmp_path / "derive.py"
    derive.write_text(DERIVE_STUB.format(python=sys.executable, log=str(log)))
    derive.chmod(0o755)
    committed = repo.dev / "generated" / "abac.auto.tfvars"
    before = committed.read_text()
    environ = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL")} | repo.env
    bin_dir = script_stubs.install(tmp_path / "stub-bin", {"derive_assignments.py": str(derive)})
    environ["PATH"] = f"{bin_dir}:{environ['PATH']}"
    result = subprocess.run(["make", "--no-print-directory", "derive-assignments", "ENV=dev", f"ENV_DIR={repo.dev}",
                             f"ACCOUNT_ENV_DIR={repo.cloud / 'envs' / 'account'}"], cwd=ROOT / "aws", text=True,
                            capture_output=True, env=environ)
    assert result.returncode == 0, result.stdout + result.stderr
    if mode == "deterministic":
        assert "--out-dir" in log.read_text()
        assert committed.read_text() == before
        overlay = repo.dev / "generated" / ".runtime" / "abac.auto.tfvars"
        assert overlay.read_text().endswith("# derived from live tags\n")
        assert repo.git("status", "--porcelain") == ""
    else:
        assert "--out-dir" not in log.read_text()
        assert committed.read_text().endswith("# derived from live tags\n")  # as before step 9


def test_the_same_env_split_reads_the_overlay_and_writes_nothing_committed(tmp_path, repo):
    from scripts import runtime_overlay as ro

    repo.commit({"aws/envs/dev/generated/abac.auto.tfvars":
                 'groups = {\n  "analysts" = { description = "Analysts" }\n}\n' + EMPTY_ABAC,
                 "aws/envs/dev/generated/masking_functions.sql": ""})
    ro.begin(repo.dev)
    ro.seal(repo.dev)
    environ = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL")} | repo.env
    result = subprocess.run(["make", "--no-print-directory", "promote", "ENV=dev", f"ENV_DIR={repo.dev}",
                             f"ACCOUNT_ENV_DIR={repo.cloud / 'envs' / 'account'}",
                             "SOURCE_ENV=dev", f"SOURCE_ENV_DIR={repo.dev}", "DEST_ENV=", "DEST_ENV_DIR="],
                            cwd=ROOT / "aws", text=True, capture_output=True, env=environ)
    assert result.returncode == 0, result.stdout + result.stderr
    assert (repo.dev / "data_access" / "abac.auto.tfvars").is_file()
    assert repo.git("status", "--porcelain") == ""


def test_a_deterministic_promotion_never_reads_prod_state_or_lists_live_policies():
    text = (ROOT / "shared" / "Makefile.shared").read_text()
    promote = text[text.index("\npromote:"):text.index("\n# make promote-to")]
    assert 'name_flags=(--state-env-dir "$$dest_env_dir" --auth' in promote
    assert ('if [ "$$($(_IS_DETERMINISTIC) "$(SOURCE_ENV_DIR)/env.auto.tfvars" 2>/dev/null)" = 1 ]; then '
            "name_flags=(--pure); fi") in promote
    assert '"$${name_flags[@]}"' in promote


def test_make_check_regenerates_without_the_overlay():
    from scripts import check_env

    seen = {}

    class Done(Exception):
        pass

    def fake_run(command, env):
        seen.update(env)
        raise Done

    scratch = check_env.Scratch.__new__(check_env.Scratch)
    scratch.cloud, scratch.make_bin = Path("/x"), "make"
    original = subprocess.run
    subprocess.run = fake_run
    try:
        with pytest.raises(Done):
            scratch.make("promote", "ENV=dev")
    finally:
        subprocess.run = original
    assert seen["GENIERAILS_NO_OVERLAY"] == "1"


@pytest.mark.parametrize("cloud", ["aws", "azure"])
@pytest.mark.parametrize("target", ["release-plan", "_release-manifest", "rehearse", "maintain"])
def test_dry_runs_of_release_targets_execute_nothing(tmp_path, repo, cloud, target):
    make = Make(tmp_path, repo, cloud)
    env = "dev" if target == "rehearse" else "prod"
    result = make(target, env, "-n", "MANIFEST=/m/manifest.json")
    assert result.returncode == 0, result.stderr
    assert make.calls() == [] and not rg.state_root(repo.cloud).exists()
    assert shlex.split  # the recipe is printed, not run


# -- the real lock opens the side-door gate for the commands that hold it ----------------

def test_rehearse_applies_dev_through_the_gate_with_its_own_lock(tmp_path, repo):
    """rehearse's real _ENV_LOCK exports its nonce; the real apply recipe it runs passes the gate."""
    make = Make(tmp_path, repo, passthrough=("apply",))
    result = make("rehearse", "dev")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "refused" not in result.stderr
    assert [c for c in make.calls() if "_apply-layer" in c]  # recorded from inside the real apply
    assert rg.passing_receipt(repo.cloud, "dev", repo.head())["applied"] is True


def test_maintain_applies_prod_governance_through_the_gate_with_its_own_lock(tmp_path, repo):
    plain = Make(tmp_path, repo)
    manifest = _planned(plain)
    assert plain("_release-manifest", "prod", f"MANIFEST={manifest}").returncode == 0
    make = Make(tmp_path, repo, passthrough=("apply-governance",))
    result = make("maintain", "prod")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "refused" not in result.stderr
    assert [c for c in make.calls() if "_apply-layer" in c and "LAYER=data_access" in c]


# -- migrate-plan ----------------------------------------------------------------------

INVENTORY_FAILS = """#!/bin/sh
echo "ERROR: external-mask inventory failed: governed_tables.json is missing" >&2
exit 2
"""
INVENTORY_FINDS = """#!/bin/sh
echo "ERROR: a mask GenieRails didn't create can resolve on a governed column" >&2
echo "  - cat.sch.t.email: rogue_mask" >&2
exit 1
"""


@pytest.mark.parametrize("inventory, expected, not_expected", [
    (INVENTORY_FAILS, "the external-mask inventory failed: governed_tables.json is missing; fix that and re-run",
     "block the cutover until they are removed"),
    (INVENTORY_FINDS, "masks GenieRails didn't create block the cutover until they are removed",
     "inventory failed"),
])
def test_migrate_plan_tells_a_failed_inventory_from_found_external_masks(make, repo, inventory, expected,
                                                                         not_expected):
    stub = make._write("inventory-case", inventory)
    result = make("migrate-plan", "prod", stubs={"external_mask_inventory.py": str(stub),
                                                 "migration.py report": "true"})
    assert result.returncode != 0, result.stdout + result.stderr  # still refused either way
    assert expected in result.stderr and not_expected not in result.stderr
    assert "ERROR:" in result.stderr  # the inventory's own output is still shown


def test_migrate_plan_passes_when_the_inventory_and_the_report_pass(make, repo):
    result = make("migrate-plan", "prod", stubs={"migration.py report": "true"})
    assert result.returncode == 0, result.stdout + result.stderr
    assert "inventory failed" not in result.stderr and "block the cutover" not in result.stderr


# -- adopted custom-mask cases (design 18.4.1): read-only, before the env lock ----------

CASES_STUB = r'''#!{python}
"""custom_masks.py live-check: records whether the env lock was held when the cases ran."""
import json, sys
from pathlib import Path
args = sys.argv[1:]
env_dir = Path(args[args.index("--env-dir") + 1])
held = "locked" if (env_dir / "generated" / ".governance.lock").exists() else "unlocked"
with open({log!r}, "a") as log:
    log.write(json.dumps(["cases", held, env_dir.name]) + "\n")
sys.exit(int(Path({rc!r}).read_text()) if Path({rc!r}).exists() else 0)
'''


def _cases_stub(make: Make) -> dict[str, str]:
    stub = make._write("cases-stub", CASES_STUB.format(python=sys.executable, log=str(make.log),
                                                      rc=str(make.tmp / "cases.rc")))
    return {"custom_masks.py live-check": str(stub)}


def test_rehearse_runs_the_custom_mask_cases_before_the_lock_and_before_any_step(make, repo):
    stubs = _cases_stub(make)
    result = make("rehearse", "dev", stubs=stubs)
    assert result.returncode == 0, result.stdout + result.stderr
    assert make.calls()[0] == ["cases", "unlocked", "dev"]
    assert make.names() == ["cases", "_derive-before-exposure", "validate-generated", "coverage-gate", "apply",
                            "_verify-access-gate"]


def test_a_failing_custom_mask_case_stops_rehearse_before_the_lock_and_the_receipt(make, repo):
    stubs = _cases_stub(make)
    make.exit_code("cases", 1)
    result = make("rehearse", "dev", stubs=stubs)
    assert result.returncode != 0
    assert make.calls() == [["cases", "unlocked", "dev"]]
    assert not rg.rehearse_receipts(repo.cloud, "dev") and _no_lock(repo, "dev")


def test_release_plan_and_release_run_the_custom_mask_cases_before_the_lock(make, repo):
    stubs = _cases_stub(make)
    assert make("rehearse", "dev", stubs=stubs).returncode == 0
    make.reset()
    result = make("release-plan", "prod", stubs=stubs)
    assert result.returncode == 0, result.stdout + result.stderr
    assert make.calls()[:2] == [["inventory", "--env-dir", str(repo.prod)], ["cases", "unlocked", "prod"]]
    manifest = Path(result.stdout.split("make release ENV=prod MANIFEST=")[-1].strip())
    make.reset()
    result = make("_release-manifest", "prod", f"MANIFEST={manifest}", stubs=stubs)
    assert result.returncode == 0, result.stdout + result.stderr
    assert ["cases", "unlocked", "prod"] in make.calls()
    assert make.names().index("cases") < make.names().index("live")
    # A failure stops release-plan before the lock: nothing under it ran and no manifest was written.
    make.exit_code("cases", 1)
    make.reset()
    result = make("release-plan", "prod", stubs=stubs)
    assert result.returncode != 0
    assert make.names() == ["inventory", "cases"] and _no_lock(repo, "prod")


# -- rehearse and release-plan run make check first ---------------------------------------

def _check_call(make: Make, env: str) -> list[str]:
    return ["check", "--env", env, "--cloud-dir", str(ROOT / make.cloud), "--makefile",
            str(ROOT / make.cloud / "Makefile")]


def test_rehearse_runs_make_check_first_before_the_lock_and_any_live_call(make, repo):
    stubs = _cases_stub(make)
    result = make("rehearse", "dev", stubs=stubs)
    assert result.returncode == 0, result.stdout + result.stderr
    first, second = make.all_calls()[:2]
    # check_env.py's arguments as make check passes them (ENV_DIR given here, so its override too).
    assert first[:3] == ["check", "--env-dir-override", str(repo.dev)] and first[-1] == "check"
    assert first[3:9] == _check_call(make, "dev")[1:]
    assert second == ["cases", "unlocked", "dev"]
    assert [c[0] for c in make.all_calls()].count("check") == 1


def test_release_plan_runs_make_check_first_before_reuse_provenance_and_the_lock(make, repo):
    stubs = _cases_stub(make)
    assert make("rehearse", "dev", stubs=stubs).returncode == 0
    repo.commit({"aws/envs/prod/ack.txt": "# none\n"})
    make.reset()
    result = make("release-plan", "prod", stubs=stubs)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "reusing dev's passing rehearsal" in result.stdout
    calls = make.all_calls()
    assert calls[0][0] == "check" and calls[0][3:9] == _check_call(make, "prod")[1:]
    assert calls[1:3] == [["inventory", "--env-dir", str(repo.prod)], ["cases", "unlocked", "prod"]]
    assert [c[0] for c in calls].count("check") == 1


def test_a_failing_check_refuses_rehearse_before_the_lock_the_receipt_and_any_live_call(make, repo):
    stubs = _cases_stub(make)
    make.exit_code("check", 1)
    result = make("rehearse", "dev", stubs=stubs)
    assert result.returncode != 0
    assert ("rehearse: refused: make check ENV=dev failed (above); nothing was locked, written or applied. "
            "Fix it, commit, then re-run make rehearse ENV=dev.") in result.stderr
    assert [c[0] for c in make.all_calls()] == ["check"]
    assert "environment lock acquired" not in result.stdout
    assert not rg.rehearse_receipts(repo.cloud, "dev") and _no_lock(repo, "dev")


def test_a_failing_check_refuses_release_plan_before_reuse_the_lock_and_any_live_call(make, repo):
    stubs = _cases_stub(make)
    assert make("rehearse", "dev", stubs=stubs).returncode == 0
    repo.commit({"aws/envs/prod/ack.txt": "# none\n"})
    receipts = len(rg.rehearse_receipts(repo.cloud, "dev"))
    make.exit_code("check", 1)
    make.reset()
    result = make("release-plan", "prod", stubs=stubs)
    assert result.returncode != 0
    assert "release-plan: refused: make check ENV=prod failed (above)" in result.stderr
    assert "reusing dev's passing rehearsal" not in result.stdout
    assert [c[0] for c in make.all_calls()] == ["check"]
    # rehearse-reuse never ran: no receipt for the new commit, no lock, no manifest.
    assert len(rg.rehearse_receipts(repo.cloud, "dev")) == receipts
    assert _no_lock(repo, "prod") and _no_lock(repo, "dev")
    assert not list(rg.manifests_dir(repo.cloud, "prod").glob("*/manifest.json"))


@pytest.mark.parametrize("dirt", ["envs", "shared"])
def test_a_dirty_checkout_refuses_rehearse_before_the_check_the_lock_and_any_live_call(make, repo, dirt):
    stubs = _cases_stub(make)
    if dirt == "envs":
        (repo.dev / "env.auto.tfvars").write_text(_legacy(DEV_ENV + "# uncommitted\n"))
    else:
        (repo.root / "shared" / "scripts" / "code.py").write_text("x = 3\n")
    result = make("rehearse", "dev", stubs=stubs)
    assert result.returncode != 0
    assert "make rehearse refused: the checkout is not clean:" in result.stderr
    assert ("aws/envs/dev/env.auto.tfvars" if dirt == "envs" else "shared/scripts/code.py") in result.stderr
    assert make.all_calls() == []  # no check, no custom-mask live check, nothing under the lock
    assert not rg.rehearse_receipts(repo.cloud, "dev") and _no_lock(repo, "dev")


def test_ignored_files_never_make_rehearse_refuse_as_dirty(make, repo):
    (repo.dev / "auth.auto.tfvars").write_text('databricks_client_id = "x"\n')
    (repo.dev / "terraform.tfstate").write_text("{}")
    assert repo.git("status", "--porcelain").strip() == ""  # both are git-ignored
    result = make("rehearse", "dev")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "not clean" not in result.stderr


def test_legacy_rehearse_and_a_refused_release_plan_run_no_check(make, repo):
    (repo.dev / "env.auto.tfvars").write_text(_legacy('genie_space_id = "x"\n'))
    assert make("rehearse", "dev").returncode == 0
    (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    assert make("release-plan", "prod").returncode != 0
    assert "check" not in [c[0] for c in make.all_calls()]


# -- a failed verify-key stops every release path ---------------------------------------

@pytest.mark.parametrize("target", ["release-plan", "_release-manifest", "legacy-release"])
def test_a_failed_verify_key_stops_before_the_mask_proof_and_applies_nothing(make, repo, target):
    proof = make._recorder("proof")
    stubs = {"resolve_env_config.py verify-key": "false", "release_helpers.py require-mask-proof": str(proof)}
    if target == "_release-manifest":
        _planned(make)
    elif target == "legacy-release":
        (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    result = make("release" if target == "legacy-release" else target, "prod", stubs=stubs)
    assert result.returncode != 0, result.stdout + result.stderr
    names = make.names()
    assert "proof" not in names
    assert not [c for c in make.calls() if c[0] in ("staged", "runner")]
    assert "_release-plan-roots" not in names and "derive-assignments" not in names
    assert not rg.release_receipts(repo.cloud, "prod") and _no_lock(repo, "prod")


@pytest.mark.parametrize("mode", ["legacy", "deterministic"])
def test_maintain_stops_when_the_verify_config_path_cannot_be_resolved(make, repo, mode):
    if mode == "legacy":
        (repo.prod / "env.auto.tfvars").write_text(_legacy(LEGACY_ENV))
    else:
        assert make("_release-manifest", "prod", f"MANIFEST={_planned(make)}").returncode == 0
        make.reset()
    proof = make._recorder("proof")
    stubs = {"resolve_env_config.py verify-key": str(make._write("key", "#!/bin/sh\necho id\n")),
             "release_helpers.py require-mask-proof": str(proof)}
    # Control: with the path resolved, the proof gets it and governance applies.
    result = make("maintain", "prod", "VERIFY_SPEC=masked", stubs=stubs)
    assert result.returncode == 0, result.stdout + result.stderr
    proofs = [c for c in make.calls() if c[0] == "proof"]
    assert proofs and proofs[0][proofs[0].index("--tfvars") + 1] == str(repo.prod / "generated" / "abac.auto.tfvars")
    assert "apply-governance" in make.names()
    make.reset()

    result = make("maintain", "prod", "VERIFY_SPEC=masked", stubs=stubs | {"runtime_overlay.py path": "false"})
    assert result.returncode != 0, result.stdout + result.stderr
    assert "maintain: could not resolve the generated ABAC config; governance was not applied." in result.stderr
    assert "proof" not in make.names() and "apply-governance" not in make.names()
    assert _no_lock(repo, "prod")
