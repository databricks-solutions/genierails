"""Compare dry runs to a frozen main fixture, without Git history or local envs."""

import hashlib
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).parents[2]
BASELINE = Path(__file__).parent / "fixtures" / "Makefile.shared.2804b3c"
BASELINE_2804B3C_SHA256 = "797622ba711d7cde33bb068ec242651cc551b1d4cf9130706062158e7729ffb7"
TARGETS = (
    ("setup", "dev"),
    ("generate", "dev"),
    ("apply", "dev"),
    ("release", "prod"),
    ("promote-to", "prod"),
    ("destroy", "dev"),
    ("migrate-state", "dev"),
)
MAKE_COMMANDS = (
    pytest.param("/usr/bin/make", id="system-make"),
    pytest.param(shutil.which("gmake"), id="gmake-4"),
)

# Every removed call site is listed with its full helper subcommand and arguments.
# Counts greater than one represent identical original call sites.
EXPECTED_HELPER_CALLS = (
    ('python3 "$(SHARED_ROOT)/scripts/make_helpers.py" strip-deterministic-defaults "$$env_dir/env.auto.tfvars"', 1),
    ('$(_MAKE_HELPERS) hcl2-guard', 1),
    ('$(_MAKE_HELPERS) validate-sections abac.auto.tfvars --message "Account config still contains non-account sections: "', 1),
    ('$(_MAKE_HELPERS) validate-sections abac.auto.tfvars --message "Data-access config still contains non-data-access sections (tag_policies now belong in envs/account): "', 1),
    ('$(_MAKE_HELPERS) manage-groups-false env.auto.tfvars', 1),
    ('$(_MAKE_HELPERS) validate-sections abac.auto.tfvars --message "Workspace config still contains shared sections: "', 1),
    ('$(_MAKE_HELPERS) has-access-placeholders "$(ENV_DIR)/env.auto.tfvars"', 1),
    ('$(_MAKE_HELPERS) promote-from "$(ENV_DIR)/env.auto.tfvars"', 2),
    ('$(_MAKE_HELPERS) valid-deployer "$(ENV_DIR)/env.auto.tfvars"', 1),
    ('$(_MAKE_HELPERS) follows-walkthrough "$(ENV_DIR)/env.auto.tfvars"', 1),
    ('$(_GOVERNANCE_MODE_OF) "$(ENV_DIR)/env.auto.tfvars"', 5),
    ('override _GOVERNANCE_MODE_OF = $(_MAKE_HELPERS) governance-mode', 1),
    ('override _GOVERNANCE_ONLY = $(_MAKE_HELPERS) governance-only', 1),
    ('override _IS_DETERMINISTIC = $(_MAKE_HELPERS) is-deterministic', 1),
    ('$(_MAKE_HELPERS) has-agents "$(1)"', 1),
    ('override _SAVED_GRANT_CHANGES = $(_MAKE_HELPERS) saved-grant-changes', 1),
    ('$(_MAKE_HELPERS) json-final "$$plan_dir/data_access/phases.json"', 1),
    ('$(_MAKE_HELPERS) catalog-map-flags \'$(DEST_CATALOG_MAP)\'', 1),
    ('$(_MAKE_HELPERS) append-import-record \\', 1),
    ('$(_MAKE_HELPERS) state-key', 1),
    ('$(_MAKE_HELPERS) migrate-state-account-groups', 1),
    ('$(_MAKE_HELPERS) migrate-state-account-group-members', 1),
    ('$(_MAKE_HELPERS) migrate-state-data-access-tag-policies', 1),
    ('$(_MAKE_HELPERS) migrate-state-workspace-move "$$old"', 1),
    ('$(_MAKE_HELPERS) migrate-state-workspace-cleanup', 1),
)

BASELINE_COMPAT_PATCHES = (
    (
        "migrate-state shell hardening prefix added by this PR",
        '\t@$(_DRY_RUN_GUARD); if [ -n "$$GENIERAILS_STATE_DIR" ]',
        '\t@set -e -o pipefail; state_list() { layer="$$1"; env_name="$$2"; output="$$("$(ROOT_RUNNER)" '
        '"$$layer" "$$env_name" state-list 2>&1)" || { echo "ERROR: terraform state list failed for $$layer" '
        ">&2; [ -z \"$$output\" ] || printf '%s\\n' \"$$output\" >&2; return 1; }; "
        '[ -z "$$output" ] || printf \'%s\\n\' "$$output"; }; '
        '$(_DRY_RUN_GUARD); if [ -n "$$GENIERAILS_STATE_DIR" ]',
    ),
    (
        "workspace move filter extracted to make_helpers with escaped address matching",
        (
            "python3 -c 'import re,sys; pattern=sys.argv[1]; [print(line.strip()) for line in sys.stdin "
            "if re.match(pattern, line.strip())]' \"^$${old}(\\\\[|$$)\""
        ),
        'python3 "$(SHARED_ROOT)/scripts/make_helpers.py" migrate-state-workspace-move "$$old"',
    ),
)

STATE_LIST_COMPAT_PATCHES = (
    (
        '"$(ROOT_RUNNER)" account $(ACCOUNT_ENV) state-list 2>/dev/null | '
        'python3 -c \'import re,sys; [print(line.strip()) for line in sys.stdin '
        'if re.match(r"^databricks_group\\\\.groups\\\\[", line.strip())]\''
    ),
    (
        '"$(ROOT_RUNNER)" account $(ACCOUNT_ENV) state-list 2>/dev/null | '
        'python3 -c \'import re,sys; [print(line.strip()) for line in sys.stdin '
        'if re.match(r"^databricks_group_member\\\\.members\\\\[", line.strip())]\''
    ),
    (
        '"$(ROOT_RUNNER)" data_access $(ENV) state-list 2>/dev/null | '
        'python3 -c \'import re,sys; [print(line.strip()) for line in sys.stdin '
        'if re.match(r"^module\\.data_access\\.databricks_tag_policy\\.policies\\\\[", line.strip())]\''
    ),
    '"$(ROOT_RUNNER)" workspace $(ENV) state-list 2>/dev/null | python3 "$(SHARED_ROOT)/scripts/make_helpers.py" migrate-state-workspace-move "$$old"',
    (
        '"$(ROOT_RUNNER)" workspace $(ENV) state-list 2>/dev/null | '
        'python3 -c \'import re,sys; pattern=r"^(databricks_tag_policy\\\\.policies|'
        'databricks_entity_tag_assignment\\\\.assignments|time_sleep\\\\.wait_for_tag_propagation|'
        'databricks_grant\\\\.(terraform_sp_manage_catalog|catalog_access)|'
        'null_resource\\\\.deploy_masking_functions|databricks_policy_info\\\\.policies|'
        'module\\\\.workspace\\\\.(databricks_tag_policy\\\\.policies|'
        'databricks_entity_tag_assignment\\\\.assignments|time_sleep\\\\.wait_for_tag_propagation|'
        'databricks_grant\\\\.(terraform_sp_manage_catalog|catalog_access)|'
        'null_resource\\\\.deploy_masking_functions|databricks_policy_info\\\\.policies))"; '
        '[print(line.strip()) for line in sys.stdin if re.match(pattern, line.strip())]\''
    ),
)


def _write_env(env_dir: Path, name: str) -> None:
    env_dir.mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'governance_mode = "legacy"\n'
        f'promote_from = "dev"\n'
        f'deployer_principal_id = "d0000000-0000-0000-0000-00000000{name[-1]}001"\n'
    )
    (env_dir / "generated").mkdir()
    (env_dir / "generated" / "abac.auto.tfvars").write_text("groups = {}\n")
    (env_dir / "generated" / "masking_functions.sql").write_text("")


def _tree(path: Path, makefile: str) -> Path:
    shared = path / "shared"
    shared.mkdir(parents=True)
    for source in (ROOT / "shared").iterdir():
        if source.name != "Makefile.shared":
            (shared / source.name).symlink_to(source, target_is_directory=source.is_dir())
    (shared / "Makefile.shared").write_text(makefile)

    cloud = path / "aws"
    cloud.mkdir()
    shutil.copy2(ROOT / "aws/Makefile", cloud / "Makefile")
    envs = cloud / "envs"
    envs.mkdir()
    _write_env(envs / "dev", "dev")
    _write_env(envs / "prod", "prod")
    (envs / "account").mkdir()
    (envs / "account" / "env.auto.tfvars").write_text('governance_mode = "legacy"\n')
    return cloud


def _baseline_for_current_comparison() -> str:
    """Apply only the documented migrate-state dry-run deltas to the frozen fixture."""
    text = BASELINE.read_text()
    for label, before, after in BASELINE_COMPAT_PATCHES:
        assert text.count(before) == 1, label
        text = text.replace(before, after)
    for before in STATE_LIST_COMPAT_PATCHES:
        state_list_call, filter_call = before.split(" | ", 1)
        state_list_call = state_list_call.replace('"$(ROOT_RUNNER)" ', "state_list ", 1)
        state_list_call = state_list_call.replace(" state-list 2>/dev/null", "")
        after = state_list_call + " | " + filter_call
        assert text.count(before) == 1, before
        text = text.replace(before, after)
    return text


def _dry_run(make: str, cloud: Path, target: str, selected_env: str) -> str:
    env = {key: value for key, value in os.environ.items() if key not in {"MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS"}}
    result = subprocess.run(
        [make, "-n", "--no-print-directory", target, f"ENV={selected_env}", f"CONFIRM_DESTROY={selected_env}"],
        cwd=cloud,
        text=True,
        capture_output=True,
        env=env,
        timeout=60,
    )
    return f"exit={result.returncode}\n{result.stdout}{result.stderr}"


def _without_helper_implementation(text: str, cloud: Path) -> str:
    # Invocation spelling is checked separately, including every argument.
    # Here only the surrounding dry-run shell and messages are compared.
    text = re.sub(
        r'python3 "[^"]*/scripts/make_helpers\.py" [^;&|\n]+',
        "<MAKE_HELPER>",
        text,
    )
    text = re.sub(
        r"python3 -c '(?:[^']|'\\'')*'(?: [^;&|\n]+)?",
        "<INLINE_HELPER>",
        text,
    )
    text = text.replace("<INLINE_HELPER>", "<MAKE_HELPER>")
    text = text.replace("<MAKE_HELPER>)", "<MAKE_HELPER>")
    text = re.sub(r"[ \t]*<MAKE_HELPER>[ \t]*", "<MAKE_HELPER>", text)
    return text.replace(str(cloud.parent), "<TREE>")


def test_every_extracted_call_site_has_expected_subcommand_and_arguments():
    current = (ROOT / "shared/Makefile.shared").read_text()
    assert sum(count for _, count in EXPECTED_HELPER_CALLS) == 30
    for invocation, count in EXPECTED_HELPER_CALLS:
        assert current.count(invocation) == count, invocation


def test_frozen_main_fixture_matches_2804b3c_blob():
    fixture = BASELINE.read_bytes()
    assert hashlib.sha256(fixture).hexdigest() == BASELINE_2804B3C_SHA256


def test_normalizer_keeps_quoted_helper_argument_mutations_visible(tmp_path):
    base = 'python3 "/repo/shared/scripts/make_helpers.py" follows-walkthrough "$(ENV_DIR)/env.auto.tfvars"\n'
    mutated = (
        'python3 "/repo/shared/scripts/make_helpers.py" follows-walkthrough '
        '"$(ENV_DIR)/env.auto.tfvars; touch /tmp/pwn"\n'
    )

    assert _without_helper_implementation(mutated, tmp_path / "cloud") != _without_helper_implementation(
        base, tmp_path / "cloud"
    )


@pytest.mark.parametrize("make", MAKE_COMMANDS)
@pytest.mark.parametrize(("target", "selected_env"), TARGETS)
def test_key_target_dry_run_matches_frozen_main(tmp_path, make, target, selected_env):
    if make is None or not Path(make).is_file():
        pytest.skip("requested make implementation is not installed")
    baseline = _tree(tmp_path / "baseline", _baseline_for_current_comparison())
    current = _tree(tmp_path / "current", (ROOT / "shared/Makefile.shared").read_text())
    assert _without_helper_implementation(
        _dry_run(make, current, target, selected_env), current
    ) == _without_helper_implementation(
        _dry_run(make, baseline, target, selected_env), baseline
    )
