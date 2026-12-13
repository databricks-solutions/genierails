import os
import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).parents[2]
CLOUD_ROOT = ROOT / "aws"
SHARED_ROOT = ROOT / "shared"
MAKE_COMMANDS = (
    pytest.param("/usr/bin/make", id="system-make"),
    pytest.param(shutil.which("gmake"), id="gmake-4"),
)


ACCOUNT_STATE = """\
databricks_group.groups["admins"]
databricks_group.groups[0]
module.account.databricks_group.groups["already"]
databricks_group.groups_extra["similar"]
databricks_group_member.members["admins|alice"]
databricks_group_member.members[0]
module.account.databricks_group_member.members["already|bob"]
databricks_group_member.members_extra["similar"]
"""

DATA_ACCESS_STATE = """\
module.data_access.databricks_tag_policy.policies["pii"]
module.account.databricks_tag_policy.policies["already"]
module.data_access.databricks_tag_policy.policies_extra["similar"]
module.data_access.databricks_entity_tag_assignment.assignments["not-a-policy"]
"""

WORKSPACE_STATE = """\
data.databricks_group.existing["admins"]
data.databricks_group.existing_extra["similar"]
module.workspace.data.databricks_group.existing["already"]
databricks_sql_endpoint.warehouse[0]
module.workspace.databricks_sql_endpoint.warehouse[0]
null_resource.genie_space_create
null_resource.genie_space_create_extra
databricks_tag_policy.policies["legacy"]
databricks_tag_policy.policies_extra["similar"]
databricks_entity_tag_assignment.assignments[0]
module.workspace.databricks_grant.catalog_access["catalog"]
module.workspace.databricks_grant.catalog_access_extra["similar"]
module.workspace.null_resource.deploy_masking_functions
module.data_access.databricks_entity_tag_assignment.assignments["owned-elsewhere"]
"""

MIGRATED_ACCOUNT_STATE = """\
module.account.databricks_group.groups["admins"]
module.account.databricks_group_member.members["admins|alice"]
module.account.databricks_tag_policy.policies["pii"]
"""

MIGRATED_DATA_ACCESS_STATE = """\
module.data_access.databricks_entity_tag_assignment.assignments["pii|catalog.schema.table.column"]
module.data_access.databricks_grant.catalog_access["catalog|analysts"]
"""

MIGRATED_WORKSPACE_STATE = """\
module.workspace.data.databricks_group.existing["admins"]
module.workspace.databricks_sql_endpoint.warehouse[0]
module.workspace.null_resource.genie_space_create
module.workspace.databricks_permissions.sql_endpoint["warehouse"]
"""

EXPECTED_CALLS = [
    'account account state-mv databricks_group.groups["admins"] module.account.databricks_group.groups["admins"]',
    "account account state-mv databricks_group.groups[0] module.account.databricks_group.groups[0]",
    (
        'account account state-mv databricks_group_member.members["admins|alice"] '
        'module.account.databricks_group_member.members["admins|alice"]'
    ),
    (
        "account account state-mv databricks_group_member.members[0] "
        "module.account.databricks_group_member.members[0]"
    ),
    'data_access dev state-rm module.data_access.databricks_tag_policy.policies["pii"]',
    'account account import module.account.databricks_tag_policy.policies["pii"] pii',
    (
        'workspace dev state-mv data.databricks_group.existing["admins"] '
        'module.workspace.data.databricks_group.existing["admins"]'
    ),
    (
        "workspace dev state-mv databricks_sql_endpoint.warehouse[0] "
        "module.workspace.databricks_sql_endpoint.warehouse[0]"
    ),
    "workspace dev state-mv null_resource.genie_space_create module.workspace.null_resource.genie_space_create",
    'workspace dev state-rm databricks_tag_policy.policies["legacy"]',
    "workspace dev state-rm databricks_entity_tag_assignment.assignments[0]",
    'workspace dev state-rm module.workspace.databricks_grant.catalog_access["catalog"]',
    "workspace dev state-rm module.workspace.null_resource.deploy_masking_functions",
]


def _clean_env() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key not in {"MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "GENIERAILS_STATE_DIR"}
    }


def _write_envs(cloud: Path) -> None:
    for name in ("account", "dev"):
        env_dir = cloud / "envs" / name
        env_dir.mkdir(parents=True)
        (env_dir / "env.auto.tfvars").write_text('governance_mode = "legacy"\n')
        (env_dir / "terraform.tfstate").write_text("{}")
    data_access = cloud / "envs" / "dev" / "data_access"
    data_access.mkdir()
    (data_access / "terraform.tfstate").write_text("{}")


def _write_runner(
    tmp_path: Path,
    account: str,
    data_access: str,
    workspace: str,
    fail_state_list_layer: str | None = None,
) -> tuple[Path, Path]:
    fixtures = tmp_path / "fixtures"
    fixtures.mkdir()
    (fixtures / "account.txt").write_text(account)
    (fixtures / "data_access.txt").write_text(data_access)
    (fixtures / "workspace.txt").write_text(workspace)
    log = tmp_path / "runner.log"
    runner = tmp_path / "runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"fixtures={fixtures}\n"
        f"log={log}\n"
        "layer=$1\n"
        "env_name=$2\n"
        "command=$3\n"
        "shift 3\n"
        f"fail_state_list_layer={fail_state_list_layer or ''}\n"
        "if [ \"$command\" = state-list ]; then\n"
        "  if [ \"$layer\" = \"$fail_state_list_layer\" ]; then echo \"terraform state list boom\" >&2; exit 23; fi\n"
        "  cat \"$fixtures/$layer.txt\"; exit 0\n"
        "fi\n"
        "printf '%s\\n' \"$layer $env_name $command $*\" >> \"$log\"\n"
    )
    runner.chmod(0o755)
    return runner, log


def _run_migrate_state(
    make: str,
    tmp_path: Path,
    account: str,
    data_access: str,
    workspace: str,
    shared: Path = SHARED_ROOT,
    fail_state_list_layer: str | None = None,
):
    if make is None or not Path(make).is_file():
        pytest.skip("requested make implementation is not installed")
    cloud = tmp_path / "cloud"
    _write_envs(cloud)
    runner, log = _write_runner(tmp_path, account, data_access, workspace, fail_state_list_layer)
    result = subprocess.run(
        [
            make,
            "--no-print-directory",
            "migrate-state",
            "ENV=dev",
            f"CLOUD_ROOT={cloud}",
            f"SHARED_ROOT={shared}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
        timeout=60,
    )
    calls = log.read_text().splitlines() if log.exists() else []
    return result, calls


@pytest.mark.parametrize("make", MAKE_COMMANDS)
def test_migrate_state_moves_only_legacy_addresses(make, tmp_path):
    result, calls = _run_migrate_state(make, tmp_path, ACCOUNT_STATE, DATA_ACCESS_STATE, WORKSPACE_STATE)

    assert result.returncode == 0, result.stdout + result.stderr
    assert calls == EXPECTED_CALLS


@pytest.mark.parametrize("make", MAKE_COMMANDS)
def test_migrate_state_empty_state_has_no_destructive_calls(make, tmp_path):
    result, calls = _run_migrate_state(make, tmp_path, "", "", "")

    assert result.returncode == 0, result.stdout + result.stderr
    assert calls == []


@pytest.mark.parametrize("make", MAKE_COMMANDS)
def test_migrate_state_already_migrated_state_is_idempotent(make, tmp_path):
    result, calls = _run_migrate_state(
        make,
        tmp_path,
        MIGRATED_ACCOUNT_STATE,
        MIGRATED_DATA_ACCESS_STATE,
        MIGRATED_WORKSPACE_STATE,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert calls == []


@pytest.mark.parametrize("make", MAKE_COMMANDS)
def test_migrate_state_reports_state_list_failure(make, tmp_path):
    result, calls = _run_migrate_state(make, tmp_path, "", "", "", fail_state_list_layer="account")

    assert result.returncode != 0
    assert "ERROR: terraform state list failed for account" in result.stderr
    assert "terraform state list boom" in result.stderr
    assert calls == []


def _shared_with_failing_helper(tmp_path: Path) -> Path:
    shared = tmp_path / "shared"
    shared.mkdir()
    for source in SHARED_ROOT.iterdir():
        if source.name != "scripts":
            (shared / source.name).symlink_to(source, target_is_directory=source.is_dir())
    scripts = shared / "scripts"
    scripts.mkdir()
    for source in (SHARED_ROOT / "scripts").iterdir():
        if source.name != "make_helpers.py":
            (scripts / source.name).symlink_to(source, target_is_directory=source.is_dir())
    helper = scripts / "make_helpers.py"
    helper.write_text(
        "#!/usr/bin/env python3\n"
        "import os, sys\n"
        "if len(sys.argv) > 1 and sys.argv[1] == 'migrate-state-account-groups':\n"
        "    print('forced helper failure', file=sys.stderr)\n"
        "    raise SystemExit(42)\n"
        f"os.execv(sys.executable, [sys.executable, {str(SHARED_ROOT / 'scripts' / 'make_helpers.py')!r}, *sys.argv[1:]])\n"
    )
    helper.chmod(0o755)
    return shared


@pytest.mark.parametrize("make", MAKE_COMMANDS)
def test_migrate_state_filter_failure_fails_target(make, tmp_path):
    shared = _shared_with_failing_helper(tmp_path)
    result, calls = _run_migrate_state(make, tmp_path, ACCOUNT_STATE, "", "", shared=shared)

    assert result.returncode != 0
    assert "forced helper failure" in result.stderr
    assert calls == []
