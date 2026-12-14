"""Integration-test cleanup deletes only what this run provably owns.

The integration account is shared with other teams. Cleanup used to delete
every Title_Case account group and every snake_case tag policy key, and to
wipe catalogs/FGAC policies/tag assignments on whatever metastore the
workspace used. These tests pin the scoped behaviour, offline (fake SDK
clients; no Databricks calls):

* a name matching the old broad pattern but lacking this run's ID suffix is
  NOT deleted, and is logged as skipped;
* names carrying this run's suffix ARE deleted;
* with no (or an invalid) run ID nothing is deleted;
* metastore-scoped cleanup runs only on the metastore this run provisioned.
"""
from __future__ import annotations

import types

import databricks.sdk as dbsdk
import pytest

from scripts import run_integration_tests as rit
from scripts import run_parallel_tests as rpt
from tests.test_run_integration_tests import _NO_STATE, _run_main  # #374's offline harness
from scripts.run_ownership import (
    metastore_owned_by_run, owned_by_run, partition_owned, valid_run_suffix,
)

SUFFIX = "a1b2c3"
OTHER_RUN = "ffee99"


# ── fakes ────────────────────────────────────────────────────────────────────

class _Groups:
    def __init__(self, names):
        self._groups = [types.SimpleNamespace(id=f"id-{n}", display_name=n) for n in names]
        self.deleted: list[str] = []

    def list(self):
        return list(self._groups)

    def delete(self, id):  # noqa: A002 - SDK signature
        self.deleted.append(next(g.display_name for g in self._groups if g.id == id))


class _TagPolicies:
    def __init__(self, keys):
        self._keys = list(keys)
        self.deleted: list[str] = []

    def list_tag_policies(self):
        return [types.SimpleNamespace(id=f"id-{k}", tag_key=k) for k in self._keys]

    def delete_tag_policy(self, tag_key):
        self.deleted.append(tag_key)
        self._keys.remove(tag_key)


class _Recorder:
    """Any attribute access/call is recorded; used to prove nothing ran."""

    def __init__(self, log, name):
        self._log, self._name = log, name

    def __getattr__(self, attr):
        return _Recorder(self._log, f"{self._name}.{attr}")

    def __call__(self, *a, **k):
        self._log.append(self._name)
        return []


class _Workspace:
    instances: list["_Workspace"] = []
    tag_keys: list[str] = []
    metastore_id = ""

    def __init__(self, **_kwargs):
        self.tag_policies = _TagPolicies(type(self).tag_keys)
        self.calls: list[str] = []
        self.metastores = types.SimpleNamespace(
            current=lambda: types.SimpleNamespace(metastore_id=type(self).metastore_id))
        self.catalogs = _Recorder(self.calls, "catalogs")
        self.config = _Recorder(self.calls, "config")
        self.warehouses = _Recorder(self.calls, "warehouses")
        self.statement_execution = _Recorder(self.calls, "statement_execution")
        type(self).instances.append(self)


class _Account:
    instances: list["_Account"] = []
    group_names: list[str] = []

    def __init__(self, **_kwargs):
        self.groups = _Groups(type(self).group_names)
        type(self).instances.append(self)


AUTH = '''databricks_account_id        = "acct"
databricks_client_id         = "cid"
databricks_client_secret     = "secret"
databricks_workspace_host    = "https://ws.example.com"
'''

# Old broad patterns: any Title_Case group, any snake_case tag key.
OTHER_TEAMS_GROUPS = ["Finance", "Analysts", "Data_Analyst", "Finance_Analyst"]
OTHER_TEAMS_KEYS = ["pii_level", "phi_level", "aml_scope", f"pii_level_{OTHER_RUN}"]


@pytest.fixture
def account(tmp_path, monkeypatch):
    envs = tmp_path / "envs"
    (envs / "dev").mkdir(parents=True)
    (envs / "dev" / "auth.auto.tfvars").write_text(AUTH)
    monkeypatch.setattr(rit, "ENVS_DIR", envs)
    monkeypatch.setattr(rit, "_TEST_SUFFIX", SUFFIX)
    monkeypatch.setattr(rit, "_PROVISIONED_METASTORE_ID", "")
    monkeypatch.setattr(rit.time, "sleep", lambda *_: None)
    _Account.instances, _Workspace.instances = [], []
    _Account.group_names = [*OTHER_TEAMS_GROUPS, "admins", "users",
                            f"Finance_Analyst_{SUFFIX}", f"Clinical_Data_Steward_{SUFFIX}",
                            f"Finance_Analyst_{OTHER_RUN}"]
    _Workspace.tag_keys = [*OTHER_TEAMS_KEYS, f"pii_level_{SUFFIX}", f"phi_level_{SUFFIX}"]
    _Workspace.metastore_id = "ms-shared"
    monkeypatch.setattr(dbsdk, "AccountClient", _Account)
    monkeypatch.setattr(dbsdk, "WorkspaceClient", _Workspace)
    return envs


# ── the predicate ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("name, owned", [
    (f"Finance_Analyst_{SUFFIX}", True),
    (f"pii_level_{SUFFIX}", True),
    ("Finance_Analyst", False),            # old Title_Case pattern, no run ID
    ("pii_level", False),                  # old snake_case pattern, no run ID
    (f"pii_level_{OTHER_RUN}", False),     # another run's suffix
    (f"pii_level{SUFFIX}", False),         # suffix without separator
    (f"_{SUFFIX}", False),                 # suffix with no stem
    (f"{SUFFIX}_pii_level", False),        # ID as prefix, not suffix
    ("", False),
])
def test_owned_by_run(name, owned):
    assert owned_by_run(name, SUFFIX) is owned


@pytest.mark.parametrize("suffix", ["", None, "a", "abc", "dev", "nosuffix", "ABCDEF", "a1b2c"])
def test_missing_or_weak_run_id_owns_nothing(suffix):
    assert not valid_run_suffix(suffix)
    names = ["Finance", "pii_level", f"x_{suffix}", "x_"]
    assert partition_owned(names, suffix) == ([], names)


def test_metastore_ownership_needs_a_recorded_matching_id():
    assert metastore_owned_by_run("ms-1", "ms-1")
    assert not metastore_owned_by_run("ms-1", "ms-2")
    assert not metastore_owned_by_run("ms-1", "")
    assert not metastore_owned_by_run("", "")


# ── groups ───────────────────────────────────────────────────────────────────

def test_force_delete_groups_deletes_only_this_runs_groups(account, capsys):
    rit._force_delete_groups("dev")

    deleted = _Account.instances[0].groups.deleted
    assert sorted(deleted) == [f"Clinical_Data_Steward_{SUFFIX}", f"Finance_Analyst_{SUFFIX}"]
    out = capsys.readouterr().out
    assert "skipped 5 not owned by this run" in out
    assert "Finance_Analyst" in out and "Skipped 5 group(s)" in out


@pytest.mark.parametrize("suffix", ["", "dev"])
def test_force_delete_groups_without_run_id_deletes_nothing(account, monkeypatch, capsys, suffix):
    monkeypatch.setattr(rit, "_TEST_SUFFIX", suffix)

    rit._force_delete_groups("dev")

    assert _Account.instances == []  # never even listed the account
    assert "nothing deleted" in capsys.readouterr().out


# ── tag policies ─────────────────────────────────────────────────────────────

def test_force_delete_tag_policies_deletes_only_this_runs_keys(account, capsys):
    rit._force_delete_tag_policies("dev")

    assert sorted(_Workspace.instances[0].tag_policies.deleted) == [
        f"phi_level_{SUFFIX}", f"pii_level_{SUFFIX}"]
    assert "Skipped 4 tag policy(s) not owned by this run" in capsys.readouterr().out


def test_force_delete_tag_policies_without_run_id_deletes_nothing(account, monkeypatch, capsys):
    monkeypatch.setattr(rit, "_TEST_SUFFIX", "")

    rit._force_delete_tag_policies("dev")

    assert _Workspace.instances == []
    assert "nothing deleted" in capsys.readouterr().out


def test_wait_for_deletion_ignores_other_teams_policies(account, monkeypatch, capsys):
    _Workspace.tag_keys = list(OTHER_TEAMS_KEYS)  # ours are gone; theirs remain
    monkeypatch.setattr(rit.time, "sleep", lambda *_: pytest.fail("waited on others' policies"))

    rit._wait_for_tag_policy_deletion("dev")

    assert "confirmed deleted" in capsys.readouterr().out


def test_pre_apply_cleanup_deletes_only_this_runs_keys(account):
    rit._cleanup_orphan_tag_policies_before_apply()

    assert sorted(_Workspace.instances[0].tag_policies.deleted) == [
        f"phi_level_{SUFFIX}", f"pii_level_{SUFFIX}"]


def test_parallel_preamble_deletes_only_this_runs_suffix(account, monkeypatch):
    # The fresh-workspace path used to delete any key ending in 4+ hex chars,
    # i.e. every other run's suffixed policies in the shared account too.
    monkeypatch.setattr(rit, "_clean_env_artifacts", lambda *_: None)
    monkeypatch.setattr(rit, "_clean_account_artifacts", lambda: None)
    monkeypatch.setattr(rit, "_step", lambda *_: None)

    rit._preamble_cleanup("dev", fresh_env=True)

    deleted = [k for w in _Workspace.instances for k in w.tag_policies.deleted]
    assert sorted(deleted) == [f"phi_level_{SUFFIX}", f"pii_level_{SUFFIX}"]


# ── metastore-scoped cleanup ─────────────────────────────────────────────────

@pytest.mark.parametrize("cleanup", [
    lambda: rit._force_delete_fgac_policies("dev", all_catalogs=True),
    lambda: rit._force_delete_tag_assignments("dev"),
    lambda: rit._drop_test_catalogs("dev"),
])
@pytest.mark.parametrize("provisioned", ["", "ms-this-run"])
def test_metastore_cleanup_skips_a_metastore_this_run_did_not_create(account, monkeypatch, capsys,
                                                                    cleanup, provisioned):
    monkeypatch.setattr(rit, "_PROVISIONED_METASTORE_ID", provisioned)
    _Workspace.metastore_id = "ms-shared"

    cleanup()

    assert _Workspace.instances[0].calls == []  # no catalog listing, auth, SQL
    assert "nothing deleted" in capsys.readouterr().out


def test_metastore_cleanup_runs_on_this_runs_metastore(account, monkeypatch):
    monkeypatch.setattr(rit, "_PROVISIONED_METASTORE_ID", "ms-this-run")
    _Workspace.metastore_id = "ms-this-run"

    rit._drop_test_catalogs("dev")

    assert "warehouses.list" in _Workspace.instances[0].calls


# ── run ID assignment ────────────────────────────────────────────────────────

@pytest.mark.parametrize("given", ["", "nosuffix"])
def test_unsuffixed_runs_get_a_run_id(monkeypatch, given):
    monkeypatch.setattr(rit, "_TEST_SUFFIX", given)
    monkeypatch.setenv("_TEST_SUFFIX", given)

    suffix = rit._ensure_run_suffix()

    assert valid_run_suffix(suffix) and rit._TEST_SUFFIX == suffix


def test_provisioned_run_id_is_kept(monkeypatch):
    monkeypatch.setattr(rit, "_TEST_SUFFIX", SUFFIX)
    assert rit._ensure_run_suffix() == SUFFIX


# ── parallel-runner teardown ─────────────────────────────────────────────────

def test_parallel_teardown_deletes_only_this_runs_resources(account):
    rpt._cleanup_account_resources(str(account / "dev" / "auth.auto.tfvars"), SUFFIX, "aws")

    assert sorted(_Account.instances[0].groups.deleted) == [
        f"Clinical_Data_Steward_{SUFFIX}", f"Finance_Analyst_{SUFFIX}"]
    assert sorted(_Workspace.instances[0].tag_policies.deleted) == [
        f"phi_level_{SUFFIX}", f"pii_level_{SUFFIX}"]


@pytest.mark.parametrize("suffix", ["", "abc"])
def test_parallel_teardown_without_run_id_deletes_nothing(account, suffix):
    rpt._cleanup_account_resources(str(account / "dev" / "auth.auto.tfvars"), suffix, "aws")

    assert _Account.instances == [] and _Workspace.instances == []


def test_parallel_phase0_reports_leftovers_and_deletes_nothing(account, tmp_path, capsys):
    # Phase 0 runs before any scenario has a run ID, so it owns nothing: it used
    # to delete every Title_Case_<hex> group, including concurrent suites' groups.
    env_file = tmp_path / "account-admin.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=acct\n")

    leftovers = rpt._report_leftover_groups(env_file, "aws")

    assert _Account.instances[0].groups.deleted == []
    assert f"Finance_Analyst_{SUFFIX}" in leftovers and "Finance" not in leftovers
    assert "left in place" in capsys.readouterr().out


# ── main(): env resolution (#374) feeds the ownership scope ─────────────────

def _main_seen(monkeypatch, tmp_path, capsys, *, envs, args, state):
    (envs / "dev").mkdir(parents=True, exist_ok=True)
    (envs / "dev" / "auth.auto.tfvars").write_text("# test auth\n")
    monkeypatch.setattr(rit, "_PROVISIONED_METASTORE_ID", "")  # restored after the test
    seen = []

    def scenario(_auth, _warehouse, _keep, *, fresh_env):
        seen.append((rit._TEST_SUFFIX, rit._PROVISIONED_METASTORE_ID, fresh_env))

    monkeypatch.setitem(rit.SCENARIOS, "quickstart", ("test", scenario))
    captured = _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart", *args],
                         state=state, allow_warehouse_resolution=True)
    assert "INTEGRATION ENV RESOLVED" in captured.out
    return seen


def test_provisioned_state_supplies_run_id_and_owned_metastore(tmp_path, monkeypatch, capsys):
    envs = tmp_path / "provisioned-envs"
    seen = _main_seen(monkeypatch, tmp_path, capsys, envs=envs, args=[],
                      state={"test_envs_dir": str(envs), "run_id": "abcdef123", "metastore_id": "ms-1"})

    assert seen == [("abcdef", "ms-1", True)]


def test_override_elsewhere_keeps_run_id_but_claims_no_metastore(tmp_path, monkeypatch, capsys):
    state_envs, other = tmp_path / "provisioned-envs", tmp_path / "other-envs"
    state_envs.mkdir()
    seen = _main_seen(monkeypatch, tmp_path, capsys, envs=other, args=["--envs-dir", str(other)],
                      state={"test_envs_dir": str(state_envs), "run_id": "abcdef123",
                             "metastore_id": "ms-1"})

    assert seen == [("abcdef", "", False)]


def test_explicit_override_without_state_gets_a_fresh_run_id(tmp_path, monkeypatch, capsys):
    envs = tmp_path / "explicit-envs"
    seen = _main_seen(monkeypatch, tmp_path, capsys, envs=envs, args=["--envs-dir", str(envs)],
                      state=_NO_STATE)

    [(suffix, metastore, fresh)] = seen
    assert valid_run_suffix(suffix) and metastore == "" and fresh is False
