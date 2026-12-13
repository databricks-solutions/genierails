import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import make_helpers


SCRIPT = Path(make_helpers.__file__)


def run_helper(*args, input_text=None):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *map(str, args)],
        input=input_text,
        text=True,
        capture_output=True,
    )


def test_governance_mode_defaults_deterministically(tmp_path):
    path = tmp_path / "env.auto.tfvars"
    path.write_text('promote_from = "qa"\n')
    result = run_helper("governance-mode", path)
    assert (result.returncode, result.stdout, result.stderr) == (0, "deterministic\n", "")


def test_governance_mode_preserves_explicit_legacy(tmp_path):
    path = tmp_path / "env.auto.tfvars"
    path.write_text('governance_mode = "legacy"\n')
    assert run_helper("governance-mode", path).stdout == "legacy\n"
    assert run_helper("is-deterministic", path).stdout == "0\n"


def test_validate_sections_preserves_message_order_and_exit_code(tmp_path):
    path = tmp_path / "abac.auto.tfvars"
    path.write_text("tag_policies = { one = {} }\ngroup_members = { two = [] }\n")
    result = run_helper(
        "validate-sections", path,
        "--forbid", "group_members", "--forbid", "tag_policies",
        "--message", "Bad: ", "--hint", "Try again.",
    )
    assert result.returncode == 1
    assert result.stdout == "Bad: group_members, tag_policies\nTry again.\n"
    assert result.stderr == ""


def test_strip_deterministic_defaults(tmp_path):
    path = tmp_path / "env.auto.tfvars"
    path.write_text(
        "before\n# GENIERAILS_DETERMINISTIC_DEFAULTS_BEGIN\nremove\n"
        "# GENIERAILS_DETERMINISTIC_DEFAULTS_END\n\nkeep\n"
    )
    assert run_helper("strip-deterministic-defaults", path).returncode == 0
    assert path.read_text() == "before\nkeep\n"


@pytest.mark.parametrize(
    ("config", "state", "expected"),
    [
        ('genie_space_title = "A"\n', {}, "1\n"),
        ("", {"resources": [{"name": "genie_space.main"}]}, "1\n"),
        ("", {"resources": []}, "0\n"),
    ],
)
def test_has_agents_reads_config_and_stdin_state(tmp_path, config, state, expected):
    path = tmp_path / "env.auto.tfvars"
    path.write_text(config)
    result = run_helper("has-agents", path, input_text=json.dumps(state))
    assert (result.returncode, result.stdout) == (0, expected)


def test_json_and_state_pipeline_helpers(tmp_path):
    phases = tmp_path / "phases.json"
    phases.write_text(json.dumps({"final": True, "steps": [{"phase": "grant", "changes": [1]}]}))
    assert run_helper("json-final", phases).stdout == "1\n"
    assert run_helper("saved-grant-changes", phases).stdout == "1\n"
    assert run_helper("state-key", input_text='module.x["key"]\n').stdout == "key\n"
    assert run_helper("filter-lines", r"^keep\[", input_text="drop\n keep[0] \n").stdout == "keep[0]\n"


def test_append_import_record_and_catalog_map_flags(tmp_path):
    path = tmp_path / "imports.jsonl"
    assert run_helper("append-import-record", path, "addr", "catalogs/c/config").returncode == 0
    assert json.loads(path.read_text()) == {
        "kind": "import", "layer": "data_access", "address": "addr", "id": "catalogs/c/config"
    }
    assert run_helper("catalog-map-flags", "a=b, ignored, c=d").stdout == "--map a=b --map c=d\n"


def test_catalog_map_shell_quoting_preserves_dollar_and_backticks():
    makefile = (SCRIPT.parents[1] / "Makefile.shared").read_text()
    assert "catalog-map-flags '$(DEST_CATALOG_MAP)'" in makefile
    result = subprocess.run(
        f'{sys.executable} "{SCRIPT}" catalog-map-flags \'src=$HOME,dst=`whoami`\'',
        shell=True,
        text=True,
        capture_output=True,
    )
    assert (result.returncode, result.stdout) == (0, "--map src=$HOME --map dst=`whoami`\n")


def test_non_hcl_helpers_work_when_hcl2_cannot_be_imported(tmp_path):
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "sitecustomize.py").write_text(
        "import builtins\n"
        "original_import = builtins.__import__\n"
        "def blocked(name, *args, **kwargs):\n"
        "    if name == 'hcl2': raise ImportError('hcl2 deliberately blocked')\n"
        "    return original_import(name, *args, **kwargs)\n"
        "builtins.__import__ = blocked\n"
    )
    env = {**os.environ, "PYTHONPATH": str(shim)}

    def blocked_helper(*args, input_text=None):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *map(str, args)],
            input=input_text,
            text=True,
            capture_output=True,
            env=env,
        )

    tfvars = tmp_path / "env.auto.tfvars"
    tfvars.write_text(
        "before\n# GENIERAILS_DETERMINISTIC_DEFAULTS_BEGIN\nremove\n"
        "# GENIERAILS_DETERMINISTIC_DEFAULTS_END\nafter\n"
    )
    phases = tmp_path / "phases.json"
    phases.write_text(json.dumps({"final": True, "steps": [{"phase": "grant", "changes": [1]}]}))
    imports = tmp_path / "imports.jsonl"
    walkthrough = tmp_path / "walkthrough.auto.tfvars"
    walkthrough.write_text("# GenieRails Dev-to-Prod Walkthrough\n")

    results = [
        blocked_helper("strip-deterministic-defaults", tfvars),
        blocked_helper("saved-grant-changes", phases),
        blocked_helper("json-final", phases),
        blocked_helper("catalog-map-flags", "a=b"),
        blocked_helper("append-import-record", imports, "address", "id"),
        blocked_helper("filter-lines", "^keep", input_text="keep\ndrop\n"),
        blocked_helper("state-key", input_text='x["key"]'),
        blocked_helper("follows-walkthrough", walkthrough),
    ]
    assert [result.returncode for result in results] == [0] * len(results)
    assert all("hcl2 deliberately blocked" not in result.stderr for result in results)


def test_hcl2_guard_preserves_original_error_without_importing_hcl2(tmp_path):
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "sitecustomize.py").write_text(
        "import builtins\n"
        "original_import = builtins.__import__\n"
        "def blocked(name, *args, **kwargs):\n"
        "    if name == 'hcl2': raise ImportError('hcl2 deliberately blocked')\n"
        "    return original_import(name, *args, **kwargs)\n"
        "builtins.__import__ = blocked\n"
    )
    dist_info = shim / "python_hcl2-8.0.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text("Metadata-Version: 2.1\nName: python-hcl2\nVersion: 8.0.0\n")
    env = {**os.environ, "PYTHONPATH": str(shim)}
    original = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                f'import sys; sys.path.insert(0, {str(SCRIPT.parents[1])!r}); '
                "from scripts.hcl2_guard import assert_supported_hcl2; assert_supported_hcl2()"
            ),
        ],
        text=True,
        capture_output=True,
        env=env,
    )
    extracted = subprocess.run(
        [sys.executable, str(SCRIPT), "hcl2-guard"],
        text=True,
        capture_output=True,
        env=env,
    )
    assert (extracted.returncode, extracted.stdout, extracted.stderr) == (
        original.returncode,
        original.stdout,
        original.stderr,
    )
    assert extracted.returncode == 1
    assert "ERROR: installed python-hcl2 8.0.0 is unsupported" in extracted.stderr
    assert "hcl2 deliberately blocked" not in extracted.stderr


def test_hcl2_guard_preserves_original_missing_hcl2_success(tmp_path):
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "sitecustomize.py").write_text(
        "import builtins, importlib.metadata\n"
        "original_import = builtins.__import__\n"
        "def blocked(name, *args, **kwargs):\n"
        "    if name == 'hcl2': raise ImportError('hcl2 deliberately blocked')\n"
        "    return original_import(name, *args, **kwargs)\n"
        "builtins.__import__ = blocked\n"
        "def missing(name): raise importlib.metadata.PackageNotFoundError(name)\n"
        "importlib.metadata.version = missing\n"
    )
    env = {**os.environ, "PYTHONPATH": str(shim)}
    inline = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                f'import sys; sys.path.insert(0, {str(SCRIPT.parents[1])!r}); '
                "from scripts.hcl2_guard import assert_supported_hcl2; assert_supported_hcl2()"
            ),
        ],
        text=True,
        capture_output=True,
        env=env,
    )
    helper = subprocess.run(
        [sys.executable, str(SCRIPT), "hcl2-guard"],
        text=True,
        capture_output=True,
        env=env,
    )
    assert (helper.returncode, helper.stdout, helper.stderr) == (
        inline.returncode,
        inline.stdout,
        inline.stderr,
    ) == (0, "", "")


@pytest.mark.parametrize(
    ("command", "args", "input_text", "expected"),
    [
        (
            "migrate-state-account-groups",
            (),
            "\n".join(
                [
                    'databricks_group.groups["admins"]',
                    "databricks_group.groups[0]",
                    'module.account.databricks_group.groups["admins"]',
                    'databricks_group.groups_extra["admins"]',
                    'data.databricks_group.groups["admins"]',
                    "",
                ]
            ),
            'databricks_group.groups["admins"]\ndatabricks_group.groups[0]\n',
        ),
        (
            "migrate-state-account-group-members",
            (),
            "\n".join(
                [
                    'databricks_group_member.members["admins|alice"]',
                    "databricks_group_member.members[0]",
                    'module.account.databricks_group_member.members["admins|alice"]',
                    'databricks_group_member.members_extra["admins|alice"]',
                    "",
                ]
            ),
            'databricks_group_member.members["admins|alice"]\ndatabricks_group_member.members[0]\n',
        ),
        (
            "migrate-state-data-access-tag-policies",
            (),
            "\n".join(
                [
                    'module.data_access.databricks_tag_policy.policies["pii"]',
                    'module.account.databricks_tag_policy.policies["pii"]',
                    'module.data_access.databricks_tag_policy.policies_extra["pii"]',
                    'databricks_tag_policy.policies["pii"]',
                    "",
                ]
            ),
            'module.data_access.databricks_tag_policy.policies["pii"]\n',
        ),
        (
            "migrate-state-workspace-move",
            ("databricks_sql_endpoint.warehouse",),
            "\n".join(
                [
                    "databricks_sql_endpoint.warehouse",
                    "databricks_sql_endpoint.warehouse[0]",
                    "module.workspace.databricks_sql_endpoint.warehouse[0]",
                    "databricks_sql_endpoint.warehouse_extra[0]",
                    "",
                ]
            ),
            "databricks_sql_endpoint.warehouse\ndatabricks_sql_endpoint.warehouse[0]\n",
        ),
        (
            "migrate-state-workspace-cleanup",
            (),
            "\n".join(
                [
                    'databricks_tag_policy.policies["pii"]',
                    "databricks_entity_tag_assignment.assignments[0]",
                    'module.workspace.databricks_grant.catalog_access["main"]',
                    "module.workspace.null_resource.deploy_masking_functions",
                    'module.data_access.databricks_entity_tag_assignment.assignments["x"]',
                    'databricks_tag_policy.policies_extra["pii"]',
                    'module.workspace.databricks_grant.catalog_access_extra["main"]',
                    "",
                ]
            ),
            (
                'databricks_tag_policy.policies["pii"]\n'
                "databricks_entity_tag_assignment.assignments[0]\n"
                'module.workspace.databricks_grant.catalog_access["main"]\n'
                "module.workspace.null_resource.deploy_masking_functions\n"
            ),
        ),
    ],
)
def test_migrate_state_filters_match_only_intended_addresses(command, args, input_text, expected):
    result = run_helper(command, *args, input_text=input_text)
    assert (result.returncode, result.stdout, result.stderr) == (0, expected, "")


def test_makefile_has_only_documented_inline_python_and_one_phony_declaration():
    text = (SCRIPT.parents[1] / "Makefile.shared").read_text()
    migrate_recipe = text[text.index("\nmigrate-state:"):text.index("\n_destroy-layer:")]
    assert "python3 -c" not in migrate_recipe
    assert "set -e -o pipefail;" in migrate_recipe
    phony = [line for line in text.splitlines() if line.startswith(".PHONY:")]
    assert len(phony) == 1
    assert "_check-deps" in phony[0].split()
