"""make release must prove masking: with a VERIFY_SPEC (or derived checks)
that leaves a masked column unchecked, verify-access could not prove the
masks, so release refuses before it takes its lock (and again before it
applies). No row-pairing key is needed up front: verify-access-keys picks and
proves one per masked table, as the admin, before release applies, and its
verify-access runs with --require-mask-checks."""

import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from tests.script_stubs import without_ci

from tests import script_stubs

SHARED = Path(__file__).resolve().parents[1]
ROOT = SHARED.parent
sys.path.insert(0, str(SHARED / "scripts"))

import release_helpers as rh  # noqa: E402


def _legacy(text: str) -> str:
    """Env config with no governance_mode was legacy before deterministic became the default."""
    return text if "governance_mode" in text else 'governance_mode = "legacy"\n' + text

MASK_POLICY = '''fgac_policies = [
  {
    name = "gr_mask_redact"
    policy_type = "POLICY_TYPE_COLUMN_MASK"
    catalog = "cat"
    to_principals = ["analysts"]
    match_condition = "hasTagValue('gr_treatment', 'redact')"
    match_alias = "gr_treatment_redact"
    function_name = "mask_redact"
    function_catalog = "cat"
    function_schema = "sch"
  },
]
'''
ROW_FILTER_ONLY = MASK_POLICY.replace("POLICY_TYPE_COLUMN_MASK", "POLICY_TYPE_ROW_FILTER")
# The live-derived assignments release promotes before it applies.
TAGGED = MASK_POLICY + '''tag_assignments = [
  { entity_type = "columns", entity_name = "cat.sch.customers.ssn", tag_key = "gr_treatment", tag_value = "redact" },
  { entity_type = "columns", entity_name = "cat.sch.notes.free_text", tag_key = "gr_treatment", tag_value = "redact" },
]
'''


def _env(tmp_path, policies=MASK_POLICY, layer="data_access", key=""):
    env = tmp_path / "prod"
    (env / layer).mkdir(parents=True)
    (env / layer / "abac.auto.tfvars").write_text(policies)
    (env / "env.auto.tfvars").write_text(_legacy(f'verify_key_column = "{key}"\n'))
    return env


def _mask(table, column, key="id"):
    return {"table": table, "column": column, "key_column": key,
            "masked_principals": ["analysts"], "unmasked_principals": ["__admin__"]}


ROW_FILTER_SPEC = {"column_masks": [], "row_filters": [
    {"table": "cat.sch.customers", "restricted_principals": ["analysts"], "unrestricted_principals": ["__admin__"]}]}
FULL_SPEC = {"column_masks": [_mask("cat.sch.customers", "ssn"), _mask("cat.sch.notes", "free_text")],
             "row_filters": []}


def _spec(tmp_path, spec) -> str:
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec) if isinstance(spec, dict) else spec)
    return str(path)


# ── no VERIFY_SPEC: no key is needed (picked per table before apply) ────────

@pytest.mark.parametrize("layer", ["data_access", "generated"])
@pytest.mark.parametrize("policies", [MASK_POLICY, TAGGED])
def test_masks_without_a_key_proceed_to_the_key_check(tmp_path, layer, policies):
    env = _env(tmp_path, policies=policies, layer=layer)
    assert rh.require_mask_proof(env, "prod", "", "") == 0


def test_a_saved_per_table_key_that_is_tagged_sensitive_refuses(tmp_path, capsys):
    env = _env(tmp_path, policies=TAGGED)
    (env / "env.auto.tfvars").write_text(_legacy('verify_key_columns = { "cat.sch.customers" = "ssn" }\n'))
    assert rh.require_mask_proof(env, "prod", "", "") == 1
    assert "row-pairing key ssn may be masked for" in capsys.readouterr().err


def test_a_key_lets_release_proceed(tmp_path):
    assert rh.require_mask_proof(_env(tmp_path), "prod", "customer_id", "") == 0


@pytest.mark.parametrize("policies", [ROW_FILTER_ONLY, "fgac_policies = []\n", ""])
def test_nothing_to_pair_needs_no_key(tmp_path, policies):
    assert rh.require_mask_proof(_env(tmp_path, policies=policies), "prod", "", "") == 0


# ── VERIFY_SPEC: its contents decide, not its path ──────────────────────────

@pytest.mark.parametrize("spec, message", [
    (ROW_FILTER_SPEC, "has no column-mask checks"),
    ({"column_masks": [], "row_filters": []}, "has no column-mask checks"),
    ({"column_masks": [_mask("cat.sch.customers", "ssn")]}, "does not check masked column(s): cat.sch.notes.free_text"),
    ("not json", "could not be read"),
])
@pytest.mark.parametrize("key", ["", "customer_id"])  # a key never rescues the spec verify-access runs
def test_a_spec_that_cannot_prove_every_mask_refuses(tmp_path, capsys, spec, message, key):
    env = _env(tmp_path, policies=TAGGED)
    assert rh.require_mask_proof(env, "prod", key, _spec(tmp_path, spec)) == 1
    err = capsys.readouterr().err
    assert message in err and "nothing was applied" in err


# Covering specs that would pass the mask-coverage check if unknown fields were
# silently dropped (strict=False). require_mask_proof must refuse them first.
@pytest.mark.parametrize("spec, field", [
    ({**FULL_SPEC, "bogus_top_level": 1}, "root.bogus_top_level"),
    ({"column_masks": [{**_mask("cat.sch.customers", "ssn"), "skip": True},
                       _mask("cat.sch.notes", "free_text")],
      "row_filters": []}, "column_masks[0].skip"),
])
def test_a_spec_with_unknown_fields_refuses_before_apply(tmp_path, capsys, spec, field):
    env = _env(tmp_path, policies=TAGGED)
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, spec)) == 1
    err = capsys.readouterr().err
    assert "could not be read" in err and field in err and "nothing was applied" in err


# Covering, policy-strength specs that verify-access itself refuses before it
# runs a check. As an applying gate that refusal comes after the apply, so
# require_mask_proof must refuse them first.
UNRUNNABLE_SPECS = {
    "keyed by the masked column": (
        {"column_masks": [_mask("cat.sch.customers", "ssn", key="ssn"), _mask("cat.sch.notes", "free_text")]},
        "pairs rows by the masked column itself: cat.sch.customers.ssn", "itself classified sensitive"),
    "unquotable key": (
        {"column_masks": [_mask("cat.sch.customers", "ssn", key="id`; --"), _mask("cat.sch.notes", "free_text")]},
        "is not runnable", "unsafe SQL identifier"),
    "unquotable extra mask table": (
        {"column_masks": [*FULL_SPEC["column_masks"], _mask("cat.sch.t;drop", "x")]},
        "is not runnable", "unsafe SQL identifier"),
    "unquotable extra row filter": (
        {**FULL_SPEC, "row_filters": [{**ROW_FILTER_SPEC["row_filters"][0], "table": "cat.sch.a b"}]},
        "is not runnable", "unsafe SQL identifier"),
}


@pytest.mark.parametrize("case", sorted(UNRUNNABLE_SPECS))
def test_a_spec_verify_access_would_refuse_refuses_before_apply(tmp_path, capsys, case):
    import verify_effective_access as vea

    spec, message, gate_message = UNRUNNABLE_SPECS[case]
    env = _env(tmp_path, policies=TAGGED)
    path = _spec(tmp_path, spec)
    # The gate verify-access run refuses it (only after release has applied) ...
    tfvars = env / "data_access" / "abac.auto.tfvars"
    with pytest.raises(SystemExit) as refused:
        vea.main(["--spec", path, "--minimum-from-tfvars", str(tfvars),
                  "--minimum-env-file", str(env / "env.auto.tfvars"), "--env-file", str(env / "env.auto.tfvars")])
    assert gate_message in str(refused.value.code)
    # ... so the pre-apply check refuses it first.
    assert rh.require_mask_proof(env, "prod", "", path) == 1
    err = capsys.readouterr().err
    assert message in err and "nothing was applied" in err


def test_a_spec_keyed_by_the_masked_column_through_the_env_key_map_refuses(tmp_path, capsys):
    env = _env(tmp_path, policies=TAGGED)
    (env / "env.auto.tfvars").write_text(_legacy('verify_key_columns = { "cat.sch.notes" = "free_text" }\n'))
    keyless = {"column_masks": [_mask("cat.sch.customers", "ssn"), _mask("cat.sch.notes", "free_text", key="")]}
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, keyless)) == 1
    assert "nothing was applied" in capsys.readouterr().err


def test_a_missing_spec_file_refuses(tmp_path, capsys):
    assert rh.require_mask_proof(_env(tmp_path), "prod", "", str(tmp_path / "absent.json")) == 1
    assert "could not be read" in capsys.readouterr().err


def test_a_spec_refuses_when_the_derivation_tfvars_are_missing(tmp_path, capsys):
    env = _env(tmp_path)
    missing = env / "data_access" / "abac.auto.tfvars"
    missing.unlink()
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, FULL_SPEC), tfvars=missing) == 1
    assert "derivation config" in capsys.readouterr().err


def test_a_keyed_spec_covering_every_masked_column_passes(tmp_path):
    env = _env(tmp_path, policies=TAGGED)
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, FULL_SPEC)) == 0


def test_a_keyless_spec_check_is_keyed_live(tmp_path):
    env = _env(tmp_path, policies=TAGGED)
    keyless = {"column_masks": [_mask("cat.sch.customers", "ssn", key=""), _mask("cat.sch.notes", "free_text")]}
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, keyless)) == 0


def test_a_spec_covering_the_column_but_omitting_a_real_tier_refuses(tmp_path, capsys):
    env = _env(tmp_path, policies=TAGGED)
    only_admin = {"column_masks": [
        {**_mask("cat.sch.customers", "ssn"), "masked_principals": []},
        {**_mask("cat.sch.notes", "free_text"), "masked_principals": []},
    ]}
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, only_admin)) == 1
    err = capsys.readouterr().err
    assert "weaker than the policy-derived gate spec" in err
    assert "analysts expected full (missing)" in err


def test_before_derivation_a_keyed_mask_spec_passes_and_is_rechecked_later(tmp_path):
    # Prod's promoted config has no tag assignments until release derives them,
    # so the pre-lock check can only demand keyed mask checks; the re-check
    # after release promotes the derived config demands full coverage.
    env = _env(tmp_path)
    one = _spec(tmp_path, {"column_masks": [_mask("cat.sch.customers", "ssn")]})
    assert rh.require_mask_proof(env, "prod", "", one) == 0
    (env / "data_access" / "abac.auto.tfvars").write_text(TAGGED)
    assert rh.require_mask_proof(env, "prod", "", one) == 1


def test_a_relative_spec_resolves_from_shared_like_verify_access(tmp_path, monkeypatch):
    env = _env(tmp_path, policies=TAGGED)
    spec = SHARED / "tests" / f".tmp-spec-{os.getpid()}.json"
    spec.write_text(json.dumps(FULL_SPEC))
    try:
        monkeypatch.chdir(tmp_path)  # make runs this from aws/ or azure/
        assert rh.require_mask_proof(env, "prod", "", f"tests/{spec.name}") == 0
    finally:
        spec.unlink()


# ── make release: refuse before the lock; re-check before apply ─────────────

def _clean_env():
    return {k: v for k, v in without_ci(os.environ).items()
            if k not in ("GNUMAKEFLAGS", "MAKEFLAGS", "MAKELEVEL", "VERIFY_KEY_COLUMN", "VERIFY_SPEC")}


def _recorders(tmp_path):
    """A make stub, a lock helper and a release helper that record their calls
    (the release helper then runs the real one)."""
    log = tmp_path / "calls"
    make = tmp_path / "make-stub"
    make.write_text(f"#!/bin/sh\nprintf 'make %s\\n' \"$*\" >> '{log}'\nexit 0\n")
    lock = tmp_path / "lock-helper"
    lock.write_text(f"#!/bin/sh\nprintf 'lock %s\\n' \"$1\" >> '{log}'\nexit 0\n")
    helper = tmp_path / "release-helper"
    helper.write_text(f"#!/bin/sh\nprintf 'release-helper %s\\n' \"$1\" >> '{log}'\n"
                      f"exec {sys.executable} '{SHARED / 'scripts' / 'release_helpers.py'}' \"$@\"\n")
    for path in (make, lock, helper):
        path.chmod(0o755)
    # The lock and release helpers are stubbed below make (their helpers can't be overridden).
    bin_dir = script_stubs.install(tmp_path / "stub-bin", {"environment_lock.py": str(lock),
                                                           "release_helpers.py": str(helper)})
    return log, {"args": [f"MAKE={make}"], "path": bin_dir}


def _release(env, overrides, *extra):
    environ = _clean_env()
    environ["PATH"] = f"{overrides['path']}:{environ['PATH']}"
    return subprocess.run(["make", "--no-print-directory", "release", "ENV=prod", f"ENV_DIR={env}",
                           *overrides["args"], *extra],
                          cwd=ROOT / "aws", text=True, capture_output=True, env=environ, timeout=120)


def _calls(log):
    return [shlex.split(line) for line in log.read_text().splitlines()] if log.exists() else []


def _names(log):
    """Each call's target or helper command, without make's flags."""
    out = []
    for call in _calls(log):
        words = [w for w in call[1:] if not w.startswith("--")]
        out.append(f"{call[0]} {words[0] if words else ''}".strip())
    return out


def test_release_refuses_before_its_lock(tmp_path):
    # The release-level regression: a row-filter-only VERIFY_SPEC against a
    # config with masks. The only call is the refusing check.
    env = _env(tmp_path)
    spec = _spec(tmp_path, ROW_FILTER_SPEC)
    log, overrides = _recorders(tmp_path)
    result = _release(env, overrides, f"VERIFY_SPEC={spec}")
    assert result.returncode != 0
    assert "nothing was applied" in result.stderr
    assert _names(log) == ["release-helper require-mask-proof"]


def test_release_refuses_an_omitted_real_tier_before_apply(tmp_path):
    env = _env(tmp_path, policies=TAGGED)
    only_admin = {"column_masks": [
        {**_mask("cat.sch.customers", "ssn"), "masked_principals": []},
        {**_mask("cat.sch.notes", "free_text"), "masked_principals": []},
    ]}
    spec = _spec(tmp_path, only_admin)
    account = tmp_path / "account"
    account.mkdir()
    (account / "abac.auto.tfvars").write_text('groups = { analysts = {} }\n')
    log, overrides = _recorders(tmp_path)
    result = _release(env, overrides, f"VERIFY_SPEC={spec}", f"ACCOUNT_ENV_DIR={account}")
    assert result.returncode != 0
    assert "analysts expected full (missing)" in result.stderr
    assert _names(log) == ["release-helper require-mask-proof"]


def test_release_refuses_a_self_keyed_spec_before_its_lock(tmp_path):
    env = _env(tmp_path, policies=TAGGED)
    spec = _spec(tmp_path, UNRUNNABLE_SPECS["keyed by the masked column"][0])
    account = tmp_path / "account"
    account.mkdir()
    (account / "abac.auto.tfvars").write_text('groups = { analysts = {} }\n')
    log, overrides = _recorders(tmp_path)
    result = _release(env, overrides, f"VERIFY_SPEC={spec}", f"ACCOUNT_ENV_DIR={account}")
    assert result.returncode != 0
    assert "pairs rows by the masked column itself" in result.stderr
    assert _names(log) == ["release-helper require-mask-proof"]


@pytest.mark.parametrize("key", ["", "customer_id"])  # no key: picked per table
def test_release_checks_before_locking_again_before_applying_then_proves_keys(tmp_path, key):
    env = _env(tmp_path, key=key)
    log, overrides = _recorders(tmp_path)
    result = _release(env, overrides)
    assert result.returncode == 0, result.stdout + result.stderr
    names = _names(log)
    assert names[:4] == ["release-helper require-mask-proof", "make _verify-access-keys-readonly",
                         "lock lock", "release-helper clear-old-receipts"], names
    promote = names.index("make promote")
    assert names[promote + 1] == "release-helper require-mask-proof", names  # re-check on the derived config
    assert names[promote + 2] == "make verify-access-keys", names  # admin key proof before any apply
    assert names.index("make apply") > promote + 2
    assert names[-2:] == ["make _verify-access-gate", "lock unlock"], names
    assert "VERIFY_REQUIRE_MASKS=1" in _calls(log)[-2]


def test_an_unprovable_key_refuses_before_the_lock_and_applies_nothing(tmp_path):
    env = _env(tmp_path)
    log, overrides = _recorders(tmp_path)
    failing = tmp_path / "make-stub"
    failing.write_text(f"#!/bin/sh\nprintf 'make %s\\n' \"$*\" >> '{log}'\n"
                       '[ "$2" = "_verify-access-keys-readonly" ] && exit 2\nexit 0\n')
    result = _release(env, overrides)
    assert result.returncode != 0
    assert _names(log) == ["release-helper require-mask-proof", "make _verify-access-keys-readonly"]
    assert "nothing was applied and the lock was not taken" in result.stderr
    assert not (env / "generated" / ".governance.lock").exists()


def test_release_verifies_strictly():
    makefile = (SHARED / "Makefile.shared").read_text()
    assert "_VERIFY_REQUIRE_FLAG = $(if $(filter 1,$(VERIFY_REQUIRE_MASKS)),--require-mask-checks,)" in makefile
    verify = makefile[makefile.index("\nverify-access:"):]
    assert "$(_VERIFY_REQUIRE_FLAG)" in verify[:verify.index("\n\n")]


def test_every_applying_verify_spec_path_has_a_semantic_minimum_guard():
    makefile = (SHARED / "Makefile.shared").read_text()
    rehearse = makefile[makefile.index("override _REHEARSE_STEPS"):makefile.index("\nrehearse:")]
    maintain = makefile[makefile.index("\nmaintain:"):makefile.index("\nvalidate:")]
    manifest = makefile[makefile.index("\n_release-manifest:"):makefile.index("\nmaintain:")]
    release_plan = makefile[makefile.index("\nrelease-plan:"):makefile.index("\n_release-manifest:")]
    release = makefile[makefile.index("\nrelease:"):makefile.index("\n# Two-phase release")]
    apply = makefile[makefile.index("\napply:"):makefile.index("\n# Read-only:")]
    verify = makefile[makefile.index("\nverify-access:"):]
    assert "require-mask-proof" in rehearse
    assert "require-mask-proof" in maintain
    assert manifest.index("$(_REQUIRE_MASK_PROOF)") < manifest.index("apply-saved")
    assert apply.count("$(_REQUIRE_MASK_PROOF)") >= 2
    assert "$(_VERIFY_MINIMUM_FLAG)" in verify[:verify.index("\n\ntest-quickstart:")]
    assert rehearse.count("$(MAKE) _verify-access-gate ENV=") == 1
    legacy_rehearse = makefile[makefile.index("\nrehearse:"):makefile.index("\n# A failed $(MAKE)")]
    assert legacy_rehearse.count("$(MAKE) _verify-access-gate ENV=") == 1
    assert "VERIFY_FROM_TFVARS= VERIFY_ENV_FILE=" in rehearse
    assert "VERIFY_FROM_TFVARS= VERIFY_ENV_FILE=" in legacy_rehearse
    assert release_plan.count("$(_REQUIRE_MASK_PROOF)") == 2
    assert "_verify-access-gate ENV=\"$(ENV)\" VERIFY_REQUIRE_MASKS=1 VERIFY_FROM_TFVARS= VERIFY_ENV_FILE=" in release
    assert "_verify-access-gate ENV=\"$(ENV)\" VERIFY_REQUIRE_MASKS=1 VERIFY_FROM_TFVARS= VERIFY_ENV_FILE=" in manifest


# ── a mask verify-access derives no check for ───────────────────────────────
# A mask on "account users" has no concrete masked tier unless the account
# config lists groups; verify-access then derives no check for its columns.
# The required coverage comes from the tags alone, so neither an unrelated
# keyed VERIFY_SPEC nor a key can let release through.

ACCOUNT_USERS = MASK_POLICY.replace('to_principals = ["analysts"]', 'to_principals = ["account users"]') + '''tag_assignments = [
  { entity_type = "columns", entity_name = "cat.sch.t.ssn", tag_key = "gr_treatment", tag_value = "redact" },
]
'''
UNRELATED_SPEC = {"column_masks": [_mask("other.sch.t", "x")], "row_filters": []}


def test_account_users_mask_and_an_unrelated_spec_refuse(tmp_path, capsys):
    env = _env(tmp_path, policies=ACCOUNT_USERS)
    missing_account = tmp_path / "account" / "abac.auto.tfvars"
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, UNRELATED_SPEC), missing_account) == 1
    assert "does not check masked column(s): cat.sch.t.ssn" in capsys.readouterr().err


@pytest.mark.parametrize("account", [None, "absent", 'groups = {}\n'])
def test_account_users_mask_with_a_key_refuses_without_concrete_groups(tmp_path, capsys, account):
    env = _env(tmp_path, policies=ACCOUNT_USERS)
    account_tfvars = None
    if account is not None:
        account_tfvars = tmp_path / "account" / "abac.auto.tfvars"
        if account != "absent":
            account_tfvars.parent.mkdir()
            account_tfvars.write_text(account)
    assert rh.require_mask_proof(env, "prod", "customer_id", "", account_tfvars) == 1
    err = capsys.readouterr().err
    assert "cat.sch.t.ssn" in err or "account config" in err
    assert "nothing was applied" in err


def test_account_users_mask_with_account_groups_and_a_key_passes(tmp_path):
    env = _env(tmp_path, policies=ACCOUNT_USERS)
    account = tmp_path / "account" / "abac.auto.tfvars"
    account.parent.mkdir()
    account.write_text('groups = { analysts = {}, viewers = {} }\n')
    assert rh.require_mask_proof(env, "prod", "customer_id", "", account) == 0


# ── required coverage follows what Terraform masks ──────────────────────────

HAS_TAG = MASK_POLICY.replace("hasTagValue('gr_treatment', 'redact')", "hasTag('gr_treatment')") + '''tag_assignments = [
  { entity_type = "columns", entity_name = "cat.sch.customers.ssn", tag_key = "gr_treatment", tag_value = "redact" },
  { entity_type = "columns", entity_name = "cat.sch.notes.free_text", tag_key = "gr_treatment", tag_value = "ssn_last4" },
]
'''
NARROW = MASK_POLICY.replace(
    "hasTagValue('gr_treatment', 'redact')",
    "hasTagValue('gr_treatment', 'redact') AND hasTagValue('region', 'us')") + '''tag_assignments = [
  { entity_type = "columns", entity_name = "cat.sch.customers.ssn", tag_key = "gr_treatment", tag_value = "redact" },
  { entity_type = "columns", entity_name = "cat.sch.customers.ssn", tag_key = "region", tag_value = "us" },
  { entity_type = "columns", entity_name = "cat.sch.notes.free_text", tag_key = "gr_treatment", tag_value = "redact" },
  { entity_type = "columns", entity_name = "cat2.sch.t.ssn", tag_key = "gr_treatment", tag_value = "redact" },
  { entity_type = "columns", entity_name = "cat2.sch.t.ssn", tag_key = "region", tag_value = "us" },
]
'''


def test_a_has_tag_mask_must_be_in_the_spec(tmp_path, capsys):
    env = _env(tmp_path, policies=HAS_TAG)
    only_ssn = _spec(tmp_path, {"column_masks": [_mask("cat.sch.customers", "ssn")]})
    assert rh.require_mask_proof(env, "prod", "", only_ssn) == 1
    assert "does not check masked column(s): cat.sch.notes.free_text" in capsys.readouterr().err


def test_only_columns_terraform_masks_are_required(tmp_path):
    # AND needs both tags on the column, and cat2 is outside the policy catalog.
    env = _env(tmp_path, policies=NARROW)
    only_ssn = _spec(tmp_path, {"column_masks": [_mask("cat.sch.customers", "ssn")]})
    assert rh.require_mask_proof(env, "prod", "", only_ssn) == 0


def test_a_mixed_case_policy_catalog_still_requires_its_columns(tmp_path, capsys):
    env = _env(tmp_path, policies=TAGGED.replace('catalog = "cat"', 'catalog = "CAT"'))
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, UNRELATED_SPEC)) == 1
    assert "does not check masked column(s): cat.sch.customers.ssn, cat.sch.notes.free_text" in capsys.readouterr().err
    covering = {"column_masks": [_mask("CAT.SCH.CUSTOMERS", "SSN"), _mask("cat.sch.Notes", "free_text")]}
    assert rh.require_mask_proof(env, "prod", "", _spec(tmp_path, covering)) == 0


def test_an_unreadable_mask_condition_refuses(tmp_path, capsys):
    env = _env(tmp_path, policies=TAGGED.replace("hasTagValue('gr_treatment', 'redact')",
                                                 "has_tag_value('gr_treatment', 'redact')"))
    assert rh.require_mask_proof(env, "prod", "customer_id", "") == 1
    assert "cannot tell which columns" in capsys.readouterr().err
