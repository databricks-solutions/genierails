"""Broad exception handlers on the verification path fail closed.

An error inside a safety check must yield a failure, never a pass. Each test
injects the error a handler used to swallow and asserts the check now fails
(and that the happy path is unchanged).
"""
import json
import sys
from pathlib import Path

import pytest

SHARED = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SHARED))
sys.path.insert(0, str(SHARED / "scripts"))

import verify_effective_access as vea  # noqa: E402
from verify_effective_access import EffectiveAccessReport, KeyPick  # noqa: E402
from verify_effective_access import TestPrincipal as Principal  # noqa: E402

READABLE = "hasTagValue('gr_treatment', 'redact')"
# snake_case is not understood by the evaluator: required_mask_columns raises ValueError.
UNREADABLE = "has_tag_value('gr_treatment', 'hidden')"


def _abac(tmp_path, second_condition):
    # payments.payment_id is masked only by the second policy, which targets no
    # concrete group ("account users"), so no check covers it: only the config
    # matcher (required_mask_columns) marks it unsafe as a row-pairing key.
    tfvars = tmp_path / "abac.auto.tfvars"
    tfvars.write_text(
        "fgac_policies = [\n"
        '  { name = "mask_redact", policy_type = "POLICY_TYPE_COLUMN_MASK", catalog = "cat",\n'
        f'    to_principals = ["analysts"], match_condition = "{READABLE}" }},\n'
        '  { name = "mask_hidden", policy_type = "POLICY_TYPE_COLUMN_MASK", catalog = "cat",\n'
        f'    to_principals = ["account users"], match_condition = "{second_condition}" }},\n'
        "]\n"
        "tag_assignments = [\n"
        '  { entity_type = "columns", entity_name = "cat.sch.payments.card", '
        'tag_key = "gr_treatment", tag_value = "redact" },\n'
        '  { entity_type = "columns", entity_name = "cat.sch.payments.payment_id", '
        'tag_key = "gr_treatment", tag_value = "hidden" },\n'
        "]\n")
    account = tmp_path / "account.auto.tfvars"
    account.write_text("groups = { analysts = {}, ops = {} }\n")
    env = tmp_path / "env.auto.tfvars"
    env.write_text("")
    return tfvars, account, env


def _args(tmp_path, condition, *extra):
    tfvars, account, env = _abac(tmp_path, condition)
    return ["--from-tfvars", str(tfvars), "--account-tfvars", str(account), "--env-file", str(env),
            "--auth-file", str(tmp_path / "auth.auto.tfvars"), "--warehouse-id", "wh-1", *extra]


@pytest.fixture
def proven_keys(monkeypatch):
    """A workspace where every masked table's key is proven (the check itself passes)."""
    calls = []

    def fake_check_pairing_keys(spec, auth_file, **kwargs):
        calls.append(kwargs.get("unsafe_by_table"))
        return {c.table.lower(): KeyPick(c.table, "payment_id", vea.SOURCE_ID_LIKE)
                for c in spec.column_masks}

    monkeypatch.setattr(vea, "check_pairing_keys", fake_check_pairing_keys)
    return calls


@pytest.fixture
def passing_live_run(monkeypatch):
    calls = []

    def fake_live(spec, auth_file, **kwargs):
        calls.append(kwargs.get("unsafe_by_table"))
        return EffectiveAccessReport(results=[vea.CheckResult("column-mask", "t", vea.PASS, "ok")])

    monkeypatch.setattr(vea, "verify_effective_access_live", fake_live)
    monkeypatch.setattr(vea, "write_result_file", lambda *a, **k: None)
    return calls


# ── (a) verify_effective_access.unsafe_key_columns: unreadable mask condition ──

def test_unsafe_key_columns_raises_on_an_unreadable_mask_condition(tmp_path):
    tfvars, account, _ = _abac(tmp_path, UNREADABLE)
    spec = vea.load_spec_from_tfvars(tfvars, account)
    # Before: the ValueError was swallowed and payment_id (masked by the
    # unreadable policy) was not marked unsafe, so it could be picked as a key.
    with pytest.raises(ValueError, match="cannot tell which columns these column masks apply to"):
        vea.unsafe_key_columns(spec.column_masks, spec.mask_config)


def test_unsafe_key_columns_happy_path_unchanged(tmp_path):
    tfvars, account, _ = _abac(tmp_path, "hasTagValue('gr_treatment', 'hidden')")
    spec = vea.load_spec_from_tfvars(tfvars, account)
    unsafe = vea.unsafe_key_columns(spec.column_masks, spec.mask_config)
    assert unsafe["cat.sch.payments"] == {"card", "payment_id"}


def test_check_keys_only_fails_instead_of_passing_on_an_unreadable_mask_condition(
        tmp_path, proven_keys, capsys):
    rc = vea.main(_args(tmp_path, UNREADABLE, "--check-keys-only"))
    assert rc == 2  # was 0: every key "proven", with payment_id never ruled out
    assert proven_keys == []  # refused before any key is picked
    err = capsys.readouterr().err
    assert "cannot tell which columns are unsafe as row-pairing keys" in err
    assert "Refusing to report success" in err


def test_check_keys_only_happy_path_still_passes(tmp_path, proven_keys):
    rc = vea.main(_args(tmp_path, "hasTagValue('gr_treatment', 'hidden')", "--check-keys-only"))
    assert rc == 0
    assert proven_keys and "payment_id" in proven_keys[0]["cat.sch.payments"]


def test_live_run_fails_instead_of_passing_on_an_unreadable_mask_condition(
        tmp_path, passing_live_run, capsys):
    rc = vea.main(_args(tmp_path, UNREADABLE, "--live"))
    assert rc == 2  # was 0 when the live checks themselves passed
    assert passing_live_run == []
    assert "Refusing to report success" in capsys.readouterr().err


def test_dry_run_print_spec_is_not_affected(tmp_path, capsys):
    # The unsafe-key set is only needed to pick keys; a dry run never picks one.
    assert vea.main(_args(tmp_path, UNREADABLE, "--print-spec")) == 0
    assert "Resolved effective-access spec:" in capsys.readouterr().out


# ── (b) deprovision_principal: best-effort cleanup, narrowed and on stderr ──

class _FailingAccount:
    def __init__(self, exc):
        self.exc = exc
        self.service_principals = self

    def delete(self, sp_id):
        raise self.exc


def _verifier(monkeypatch, exc):
    monkeypatch.setenv(vea.LIVE_ENV_FLAG, "1")
    verifier = object.__new__(vea.EffectiveAccessVerifier)
    monkeypatch.setattr(vea.EffectiveAccessVerifier, "account", _FailingAccount(exc), raising=False)
    return verifier


def test_deprovision_cleanup_failure_warns_on_stderr(monkeypatch, capsys):
    principal = Principal("analysts", "gr-verify-analysts", "app-1", "s", sp_id="sp-1")
    _verifier(monkeypatch, OSError("api down")).deprovision_principal(principal)
    captured = capsys.readouterr()
    assert "WARNING: could not delete gr-verify-analysts: api down" in captured.err
    assert captured.out == ""


def test_deprovision_unexpected_error_is_not_swallowed(monkeypatch):
    principal = Principal("analysts", "gr-verify-analysts", "app-1", "s", sp_id="sp-1")
    with pytest.raises(TypeError):
        _verifier(monkeypatch, TypeError("a bug")).deprovision_principal(principal)


# ── (b, justified broad) release_gate.drop_superseded_saved_plans ──────────
# Post-receipt cleanup: kept `except Exception` so it can never crash, fail or
# pass a release whose receipt is already written; it warns on stderr naming
# the path and exception type, never the exception message.

from scripts import release_gate as rg  # noqa: E402

SECRET = "dapi-secret-marker-must-not-print"


def _manifests(tmp_path, monkeypatch):
    root = tmp_path / "manifests"
    current = root / "b-current" / "manifest.json"
    older = root / "a-older" / "manifest.json"
    for path, created in ((current, "2026-12-02"), (older, "2026-12-01")):
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"kind": "release-manifest", "env": "dev", "id": path.parent.name,
                                    "created_at": created}))
    monkeypatch.setattr(rg, "cloud_dir_of", lambda env_dir: tmp_path)
    monkeypatch.setattr(rg, "manifests_dir", lambda cloud_dir, env: root)
    return current, older


def test_per_manifest_cleanup_error_warns_with_type_only_and_does_not_raise(tmp_path, monkeypatch, capsys):
    current, older = _manifests(tmp_path, monkeypatch)

    def boom(*args, **kwargs):
        raise RuntimeError(SECRET)

    monkeypatch.setattr(rg, "released_by", boom)
    assert rg.drop_superseded_saved_plans(tmp_path / "envs" / "dev", "dev", current) == []
    captured = capsys.readouterr()
    assert f"WARNING: superseded saved-plan cleanup failed for {older} (RuntimeError)" in captured.err
    assert SECRET not in captured.out + captured.err


def test_outer_cleanup_error_warns_with_type_only_and_does_not_raise(tmp_path, monkeypatch, capsys):
    current, _ = _manifests(tmp_path, monkeypatch)

    def boom(*args, **kwargs):
        raise KeyError(SECRET)

    monkeypatch.setattr(rg, "manifests_dir", boom)
    assert rg.drop_superseded_saved_plans(tmp_path / "envs" / "dev", "dev", current) == []
    captured = capsys.readouterr()
    assert f"WARNING: superseded saved-plan cleanup failed for {current} (KeyError)" in captured.err
    assert SECRET not in captured.out + captured.err
