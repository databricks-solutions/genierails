import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import hcl2
import pytest

from tests.terraform_helpers import (
    OFFLINE_MARKERS,
    required,
    session_plugin_cache,
    shared_copy,
    skip_if_providers_unavailable,
    tf,
    tf_env,
    tf_init,
)


SHARED = Path(__file__).parents[1]
MODULE_MAIN = SHARED / "modules/data_access/main.tf"
MODULE_VARIABLES = SHARED / "modules/data_access/variables.tf"
ROOT_MAIN = SHARED / "roots/data_access/main.tf"
MAKEFILE = SHARED / "Makefile.shared"
VALIDATOR = SHARED / "scripts/validate_classification_config.py"
ROOT = SHARED / "roots/data_access"
SHARED_TEMPLATE = SHARED / "env.auto.tfvars.example"


def test_classification_is_opt_in_and_forwarded_by_the_root():
    variables = MODULE_VARIABLES.read_text()
    start = variables.index('variable "enable_classification"')
    body = variables[start : variables.index("}\n", start) + 2]

    assert "default     = false" in body
    assert "enable_classification" in ROOT_MAIN.read_text()
    assert "= var.enable_classification" in ROOT_MAIN.read_text()


def test_auto_tagging_defaults_to_preserving_ui_state_and_is_forwarded_by_the_root():
    variables = MODULE_VARIABLES.read_text()
    start = variables.index('variable "enable_auto_tagging"')
    body = variables[start : variables.index("}\n", start) + 2]

    assert "default     = null" in body
    root = ROOT_MAIN.read_text()
    assert 'variable "enable_auto_tagging"' in root
    assert "enable_auto_tagging                      = var.enable_auto_tagging" in root


def test_shared_setup_template_never_explicitly_disables_ui_auto_tagging():
    config = hcl2.loads(SHARED_TEMPLATE.read_text())
    assert "enable_auto_tagging" not in config
    assert "# enable_auto_tagging = true" in SHARED_TEMPLATE.read_text()


def test_classification_is_scoped_to_governed_uc_schemas():
    source = MODULE_MAIN.read_text()

    assert "var.enable_classification ? local.classification_catalog_schemas : {}" in source
    assert 'parent   = "catalogs/${each.key}"' in source
    assert "names = each.value" in source
    assert "distinct(local._classification_catalogs)" in source
    assert "classification_existing_schemas" in source
    assert "prevent_destroy = true" in source


def test_auto_tagging_is_tri_state_and_explicit_false_emits_no_configs():
    source = MODULE_MAIN.read_text()

    assert "var.enable_classification ? local.classification_catalog_schemas : {}" in source
    assert "var.enable_auto_tagging == null ? lookup(" in source
    assert "var.classification_existing_auto_tag_configs, each.key, []" in source
    assert ") : var.enable_auto_tagging ? [" in source
    assert "] : []" in source


def test_auto_tagging_true_emits_configs_for_dev_to_prod_types():
    source = MODULE_MAIN.read_text()

    expected = {
        "class.card_security_code",
        "class.credit_card",
        "class.date_of_birth",
        "class.email_address",
        "class.name",
        "class.phone_number",
        "class.us_ssn",
    }
    assert all(f'"{tag}"' in source for tag in expected)
    assert ") : var.enable_auto_tagging ? [" in source
    assert 'auto_tagging_mode  = "AUTO_TAGGING_ENABLED"' in source


def _terraform_test(tmp_path, *args):
    """terraform test in a copy of the data_access root (never the real one)."""
    root = shared_copy(tmp_path) / "roots" / "data_access"
    env = tf_env(tmp_path)
    tf_init(root, env=env)
    return tf(root, "test", *args, env=env)


def test_auto_tagging_opt_in_plan_covers_default_off_and_enabled_configs(tmp_path):
    plan_test = _terraform_test(tmp_path, '-no-color', '-filter=tests/auto_tagging_opt_in.tftest.hcl')
    assert plan_test.returncode == 0, plan_test.stdout + plan_test.stderr
    assert 'run "classification_scans_without_auto_tagging"... pass' in plan_test.stdout
    assert 'run "auto_tagging_emits_all_dev_to_prod_classifier_types"... pass' in plan_test.stdout
    assert 'run "ui_auto_tagging_survives_import_plan"... pass' in plan_test.stdout


def test_enable_classification_target_is_a_classification_only_apply():
    source = MAKEFILE.read_text()
    start = source.index("enable-classification:")
    body = source[start : source.index("\ngenerate:", start)]

    assert "_guarded-bootstrap _guard-workspace-target" in body
    assert "validate_classification_config.py" in body
    assert "-target=module.data_access.databricks_data_classification_catalog_config.classification" in body
    assert "abac.auto.tfvars" not in body
    assert "_apply-layer" not in body
    # The masking SQL stand-in is for the import alone, and only while the file is missing.
    assert body.count("masking_sql_file=/dev/null") == 1
    assert 'if [ ! -e "$(ENV_DIR)/$(DATA_ACCESS_SUBDIR)/masking_functions.sql" ]' in body
    apply = body[body.index('"$(ROOT_RUNNER)" data_access "$(ENV)" apply'):]
    assert "masking_sql" not in apply


REPO = SHARED.parent
CLASSIFICATION_ADDRESS = (
    'module.data_access.databricks_data_classification_catalog_config.classification["fresh_catalog"]'
)
# prepare_classification_config.py reads the live catalog config (Databricks
# API); this stand-in reports fresh_catalog as existing, so make imports it.
PREPARE_STUB = '''import pathlib, sys
out = pathlib.Path(sys.argv[1]) / "data_access" / "classification.auto.tfvars"
out.write_text('classification_existing_schemas = { fresh_catalog = ["agent"] }\\n'
               'classification_all_schemas = []\\n'
               'classification_existing_auto_tag_configs = {}\\n')
print("fresh_catalog")
'''
# Nothing in auth resolves: .invalid never does, so no call reaches an account.
OFFLINE_AUTH = '''databricks_account_id     = "account"
databricks_workspace_host = "https://example.invalid"
databricks_workspace_id   = "123"
databricks_client_id      = "client"
databricks_client_secret  = "secret"
'''


def _genie_first_env(tmp_path, cloud):
    """An env as make setup + make generate MODE=genie leave it: no masking_functions.sql."""
    shared = shared_copy(tmp_path)
    (shared / "scripts" / "discover_agent_tables.py").write_text("")  # Genie API; tables given below
    (shared / "scripts" / "prepare_classification_config.py").write_text(PREPARE_STUB)
    cloud_root = tmp_path / cloud
    cloud_root.mkdir()
    environ = {
        key: value for key, value in os.environ.items()
        if key not in ("MAKEFLAGS", "MAKELEVEL", "MFLAGS", "ENV", "MODE")
        and not key.startswith(("TF_VAR_", "TF_CLI_ARGS", "DATABRICKS_", "GENIERAILS_", "ARM_", "AWS_"))
    }
    environ |= {"TF_IN_AUTOMATION": "1", "GIT_CONFIG_GLOBAL": os.devnull,
                "TF_PLUGIN_CACHE_DIR": str(session_plugin_cache())}

    def make(*args):
        return subprocess.run(
            ["make", "--no-print-directory", *args, f"CLOUD_ROOT={cloud_root}", f"SHARED_ROOT={shared}"],
            cwd=REPO / cloud, text=True, capture_output=True, env=environ, timeout=900,
        )

    setup = make("setup", "ENV=dev")
    assert setup.returncode == 0, setup.stdout + setup.stderr
    env_dir = cloud_root / "envs" / "dev"
    template = SHARED / "examples" / "dev_to_prod"
    config = (template / "env.auto.tfvars.example").read_text()
    config = (config.replace("<your-deployer-principal-id>", "d0000000-0000-0000-0000-00000000d001")
              .replace("<most-privileged-group>", "payments_ops")
              .replace("<least-privileged-group>", "viewers"))
    config, found = re.subn(r"(?m)^[ \t#]*enable_classification\s*=.*$", "enable_classification = true", config)
    (env_dir / "env.auto.tfvars").write_text(config if found else config + "\nenable_classification = true\n")
    (env_dir / "agents" / "my_agent.auto.tfvars").write_text(
        (template / "agent.auto.tfvars.example").read_text()
        .replace("<your-genie-space-id>", "01ef7b3c2a4d5e6f")
        .replace("<group-that-may-run-the-agent>", "viewers"))
    (env_dir / "auth.auto.tfvars").write_text(OFFLINE_AUTH)
    (env_dir / "data_access" / "discovered_uc_tables.auto.tfvars").write_text(
        'discovered_uc_tables = ["fresh_catalog.agent.orders"]\n')
    return env_dir / "data_access", make


def _terraform_output(result) -> str:
    output = result.stdout + result.stderr
    if "+ terraform import" not in output and not required() and any(m in output for m in OFFLINE_MARKERS):
        pytest.skip("Terraform providers not downloadable (offline)")
    return " ".join(output.split())  # Terraform wraps its diagnostics


@pytest.mark.skipif(shutil.which("terraform") is None, reason="terraform not installed")
@pytest.mark.parametrize("cloud", ["aws", "azure"])
def test_enable_classification_imports_right_after_a_genie_first_generate(tmp_path, cloud):
    """make enable-classification's import, with real Terraform, while masking_functions.sql is missing.

    terraform import walks the whole data_access configuration, which hashes the
    masking SQL; without the import's stand-in it failed there ("no such file
    or directory") and imported nothing. Offline, the walk now gets as far as
    the provider's read of the catalog config, which can't reach .invalid.
    """
    layer_dir, make = _genie_first_env(tmp_path, cloud)
    sql = layer_dir / "masking_functions.sql"
    before = sorted(path.name for path in layer_dir.iterdir())

    result = make("enable-classification", "ENV=dev")
    output = _terraform_output(result)

    assert "+ terraform import -var-file=" in output, output
    i = output.find("no such file or directory")
    assert "filesha256" not in output and i < 0, output[max(0, i - 400):i + 40]
    assert "-var=masking_sql_file=/dev/null" in output
    assert "normalized_masking_sql: Read complete" in output, output
    assert f"{CLASSIFICATION_ADDRESS}: Import prepared!" in output, output
    # It stops only where the provider would need the workspace (offline here).
    assert result.returncode != 0
    assert "failed to get data_classification_catalog_config" in output, output
    # No placeholder SQL, nor any other new file next to the env's config.
    assert not sql.exists() and not (layer_dir.parent / "masking_functions.sql").exists()
    after = sorted(path.name for path in layer_dir.iterdir())
    assert set(after) - set(before) <= {".terraform", "classification.auto.tfvars"}, after


@pytest.mark.skipif(shutil.which("terraform") is None, reason="terraform not installed")
def test_enable_classification_imports_with_an_existing_masking_sql_unchanged(tmp_path):
    layer_dir, make = _genie_first_env(tmp_path, "aws")
    sql = layer_dir / "masking_functions.sql"
    sql.write_text("-- keep me\n")
    sql.chmod(0o444)  # any write to it would fail the import
    mtime = sql.stat().st_mtime_ns

    output = _terraform_output(make("enable-classification", "ENV=dev"))

    assert "+ terraform import -var-file=" in output, output
    assert "masking_sql_file=/dev/null" not in output  # the env's own file is the one read
    assert "normalized_masking_sql: Read complete" in output, output
    assert sql.read_text() == "-- keep me\n" and sql.stat().st_mtime_ns == mtime


@pytest.mark.skipif(shutil.which("terraform") is None, reason="terraform not installed")
def test_only_the_classification_import_tolerates_a_missing_masking_sql(tmp_path):
    """Ordinary plans still fail closed on a missing masking_functions.sql."""
    layer_dir, make = _genie_first_env(tmp_path, "aws")
    _terraform_output(make("enable-classification", "ENV=dev"))  # prepares the layer's tfvars and init
    runner = tmp_path / "shared" / "scripts" / "terraform_layer.sh"
    environ = {key: value for key, value in os.environ.items()
               if not key.startswith(("TF_VAR_", "TF_CLI_ARGS", "DATABRICKS_", "GENIERAILS_", "MAKE"))}
    environ |= {"LAYER_ENV_DIR": str(layer_dir), "TF_IN_AUTOMATION": "1",
                "GIT_CONFIG_GLOBAL": os.devnull, "TF_PLUGIN_CACHE_DIR": str(session_plugin_cache())}

    def plan(*args):
        result = subprocess.run([str(runner), "data_access", "dev", "plan", "-no-color", "-refresh=false", *args],
                                text=True, capture_output=True, env=environ, timeout=900)
        return result, " ".join((result.stdout + result.stderr).split())

    normal, output = plan()
    assert normal.returncode != 0
    assert "filesha256" in output and "masking_functions.sql" in output and "no such file or directory" in output
    # The classification-only apply's plan needs no stand-in: it never reads the SQL.
    targeted, output = plan("-target=module.data_access.databricks_data_classification_catalog_config.classification")
    assert targeted.returncode == 0, output
    assert f"{CLASSIFICATION_ADDRESS} will be created" in output
    assert not (layer_dir / "masking_functions.sql").exists()


def test_data_access_root_unions_all_effective_tables_for_grants_and_classification():
    source = ROOT_MAIN.read_text()

    assert 'variable "genie_spaces"' in source
    assert "flatten([for space in var.genie_spaces : space.uc_tables])" in source
    assert "var.discovered_uc_tables" in source
    assert "full_uc_tables = [for t in local.configured_uc_tables" in source
    assert "full_discovered_uc_tables = [for t in var.discovered_uc_tables" in source
    assert "full_effective_uc_tables = distinct(concat" in source
    assert "classification_uc_tables                 = local.full_effective_uc_tables" in source


def test_classification_and_grant_footprints_are_independent():
    source = MODULE_MAIN.read_text()

    assert "for t in var.classification_uc_tables" in source
    assert "for catalog in distinct(local._classification_catalogs)" in source
    assert "for schema in local.classification_uc_schemas" in source
    assert "for t in local.effective_uc_tables" in source

    grant_section = source[source.index('resource "databricks_grant"') :]
    assert "classification_uc_tables" not in grant_section


def test_full_apply_plan_unions_space_and_discovered_tables_into_grants(tmp_path):
    plan_test = _terraform_test(tmp_path, '-filter=tests/grant_isolation.tftest.hcl')
    assert plan_test.returncode == 0, plan_test.stdout + plan_test.stderr


def test_classification_plan_unions_live_scope_and_second_env_cannot_shrink_it(tmp_path):
    plan_test = _terraform_test(tmp_path, '-filter=tests/classification_scope_union.tftest.hcl')
    assert plan_test.returncode == 0, plan_test.stdout + plan_test.stderr


def test_prepare_resolves_two_part_tables_and_preserves_all_schema_scope(tmp_path, monkeypatch, capsys):
    env_dir = tmp_path / "envs" / "dev"
    (env_dir / "data_access").mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'enable_classification = true\nuc_catalog = "real_catalog"\n'
        'uc_tables = ["schema_a.table_a"]\n'
    )
    (env_dir / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://example.invalid"\n'
        'databricks_client_id = "client"\ndatabricks_client_secret = "secret"\n'
    )

    spec = importlib.util.spec_from_file_location(
        "prepare_classification_config",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    requested = []

    class FakeClassification:
        def get_catalog_config(self, name):
            requested.append(name)
            return SimpleNamespace(
                included_schemas=None,
                auto_tag_configs=[
                    {
                        "classification_tag": "class.phone_number",
                        "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
                    },
                    {
                        "classification_tag": "class.email_address",
                        "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
                    },
                ],
            )

    client_kwargs = {}

    def fake_workspace_client(**kwargs):
        client_kwargs.update(kwargs)
        return SimpleNamespace(data_classification=FakeClassification())

    monkeypatch.setattr(
        module,
        "WorkspaceClient",
        fake_workspace_client,
    )
    monkeypatch.setattr(module.sys, "argv", ["prepare", str(env_dir)])

    assert module.main() == 0
    assert client_kwargs["custom_headers"] is None
    assert requested == ["catalogs/real_catalog/config"]
    generated = (env_dir / "data_access/classification.auto.tfvars").read_text()
    assert 'classification_all_schemas = ["real_catalog"]' in generated
    assert 'classification_tag = "class.email_address"' in generated
    assert 'auto_tagging_mode  = "AUTO_TAGGING_ENABLED"' in generated
    assert generated.index('classification_tag = "class.phone_number"') < generated.index(
        'classification_tag = "class.email_address"'
    )
    assert "WARNING: real_catalog classification includes ALL schemas" in capsys.readouterr().err


def test_prepare_includes_imported_genie_discovery_in_classification_scope(
    tmp_path, monkeypatch
):
    env_dir = tmp_path / "envs" / "dev"
    (env_dir / "data_access").mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'enable_classification = true\nuc_tables = []\n'
        'genie_spaces = [{ genie_space_id = "space-123" }]\n'
    )
    (env_dir / "data_access/discovered_uc_tables.auto.tfvars").write_text(
        'discovered_uc_tables = ["imported_catalog.agent.orders"]\n'
    )
    (env_dir / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://example.invalid"\n'
        'databricks_client_id = "client"\ndatabricks_client_secret = "secret"\n'
    )

    spec = importlib.util.spec_from_file_location(
        "prepare_classification_config_discovered",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    requested = []

    class FakeClassification:
        def get_catalog_config(self, name):
            requested.append(name)
            raise module.NotFound("missing")

    monkeypatch.setattr(
        module,
        "WorkspaceClient",
        lambda **_: SimpleNamespace(data_classification=FakeClassification()),
    )
    monkeypatch.setattr(module.sys, "argv", ["prepare", str(env_dir)])

    assert module.main() == 0
    assert requested == ["catalogs/imported_catalog/config"]


def test_prepare_seeds_aws_classification_with_serverless_usage_policy(
    tmp_path, monkeypatch
):
    env_dir = tmp_path / "envs" / "dev"
    (env_dir / "data_access").mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'enable_classification = true\n'
        'uc_tables = ["imported_catalog.agent.orders"]\n'
    )
    (env_dir / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://example.invalid"\n'
        'databricks_workspace_id = "12345"\n'
        'databricks_client_id = "client"\n'
        'databricks_client_secret = "secret"\n'
        'serverless_usage_policy_id = "policy-123"\n'
    )

    spec = importlib.util.spec_from_file_location(
        "prepare_classification_config_aws_policy",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    class FakeClassification:
        def get_catalog_config(self, _name):
            raise module.NotFound("missing")

    api_calls = []
    client_kwargs = {}

    class FakeAPI:
        def do(self, method, path, **kwargs):
            api_calls.append((method, path, kwargs))
            return {}

    def fake_workspace_client(**kwargs):
        client_kwargs.update(kwargs)
        return SimpleNamespace(
            data_classification=FakeClassification(), api_client=FakeAPI()
        )

    monkeypatch.setattr(module, "WorkspaceClient", fake_workspace_client)
    monkeypatch.setattr(module.sys, "argv", ["prepare", str(env_dir)])

    assert module.main() == 0
    assert client_kwargs["custom_headers"] == {
        "X-Databricks-Org-Id": "12345"
    }
    assert api_calls == [
        (
            "POST",
            "/api/data-classification/v1/catalogs/imported_catalog/config",
            {
                "body": {
                    "included_schemas": {"names": ["agent"]},
                    "auto_tag_configs": [],
                    "usage_policy_id": "policy-123",
                },
            },
        )
    ]
    assert (env_dir / "data_access/classification.auto.tfvars").read_text() == (
        'classification_existing_schemas = {\n'
        '  "imported_catalog" = ["agent"]\n'
        '}\nclassification_all_schemas = []\n'
        'classification_existing_auto_tag_configs = {\n'
        '  "imported_catalog" = [\n'
        '  ]\n'
        '}\n'
    )


@pytest.mark.parametrize("caller", ["check", "plan"])
def test_read_only_callers_never_create_classification_config(tmp_path, monkeypatch, caller):
    env_dir = tmp_path / "envs/dev"
    (env_dir / "data_access").mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'enable_classification = true\nuc_tables = ["catalog.schema.table"]\n'
    )
    (env_dir / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://example.invalid"\n'
        'databricks_client_id = "client"\ndatabricks_client_secret = "secret"\n'
        'serverless_usage_policy_id = "policy-123"\n'
    )
    spec = importlib.util.spec_from_file_location(
        f"prepare_classification_read_only_{caller}",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    writes = []

    class FakeClassification:
        def get_catalog_config(self, _name):
            raise module.NotFound("missing")

    fake = SimpleNamespace(
        data_classification=FakeClassification(),
        api_client=SimpleNamespace(do=lambda *args, **kwargs: writes.append((args, kwargs))),
    )
    monkeypatch.setattr(module, "WorkspaceClient", lambda **_: fake)
    monkeypatch.setattr(module.sys, "argv", ["prepare", str(env_dir), "--read-only"])

    assert module.main() == 0
    assert writes == []
    makefile = (SHARED / "Makefile.shared").read_text()
    check_env = (SHARED / "scripts/check_env.py").read_text()
    if caller == "plan":
        assert "plan: override CLASSIFICATION_READ_ONLY := 1" in makefile
    else:
        assert '"CLASSIFICATION_READ_ONLY": "1"' in check_env


def test_prepare_classification_reports_missing_auth_as_missing(tmp_path):
    (tmp_path / "env.auto.tfvars").write_text("enable_classification = true\n")
    with pytest.raises(SystemExit, match=r"auth\.auto\.tfvars is missing"):
        # The missing file is distinguished before HCL parsing; malformed auth
        # continues to use the secret-safe generic parse error.
        spec = importlib.util.spec_from_file_location(
            "prepare_classification_missing_auth",
            SHARED / "scripts/prepare_classification_config.py",
        )
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
        module._load(tmp_path / "auth.auto.tfvars")


def test_data_access_plan_and_apply_refresh_classification_without_swallowing_errors():
    source = MAKEFILE.read_text()
    prepare = source[source.index("_prepare-classification:") : source.index("_plan-layer:")]
    plan = source[source.index("_plan-layer:") : source.index("plan:", source.index("_plan-layer:"))]
    apply = source[source.index("_apply-layer:") : source.index("apply:", source.index("_apply-layer:"))]

    assert "prepare_classification_config.py" in prepare
    assert '|| exit 1' in prepare
    assert "@set -e" in plan
    assert "_prepare-classification" in plan
    assert "_prepare-classification" in apply
    assert "classification.auto.tfvars" in apply


def test_classification_validator_requires_opt_in_and_accepts_space_footprint(tmp_path):
    import subprocess
    import sys

    config = tmp_path / "env.auto.tfvars"
    config.write_text('genie_spaces = [{ uc_tables = ["cat.schema.table"] }]\n')
    disabled = subprocess.run([sys.executable, VALIDATOR, config], capture_output=True, text=True)
    assert disabled.returncode == 1
    assert "enable_classification = true" in disabled.stderr

    config.write_text(
        'enable_classification = true\n'
        'genie_spaces = [{ uc_tables = ["cat.schema.table"] }]\n'
    )
    enabled = subprocess.run([sys.executable, VALIDATOR, config], capture_output=True, text=True)
    assert enabled.returncode == 0


def test_classification_validator_accepts_imported_genie_discovery(tmp_path):
    import subprocess
    import sys

    config = tmp_path / "env.auto.tfvars"
    config.write_text(
        'enable_classification = true\nuc_tables = []\n'
        'genie_spaces = [{ genie_space_id = "space-123" }]\n'
    )
    data_access = tmp_path / "data_access"
    data_access.mkdir()
    (data_access / "discovered_uc_tables.auto.tfvars").write_text(
        'discovered_uc_tables = ["imported_catalog.agent.orders"]\n'
    )

    enabled = subprocess.run(
        [sys.executable, VALIDATOR, config], capture_output=True, text=True
    )
    assert enabled.returncode == 0, enabled.stderr


def test_prepare_classification_reports_malformed_discovery_cleanly(tmp_path, capsys):
    spec = importlib.util.spec_from_file_location(
        "prepare_classification_config_malformed",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    (tmp_path / "data_access").mkdir()
    (tmp_path / "env.auto.tfvars").write_text("enable_classification = true\n")
    (tmp_path / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://example.invalid"\n'
        'databricks_client_id = "client"\ndatabricks_client_secret = "secret"\n'
    )
    (tmp_path / "data_access/discovered_uc_tables.auto.tfvars").write_text(
        'discovered_uc_tables = "cat.schema.table"\n'
    )
    old_argv = sys.argv
    try:
        sys.argv = ["prepare_classification_config.py", str(tmp_path)]
        assert module.main() == 1
    finally:
        sys.argv = old_argv
    assert "ERROR: invalid discovered footprint" in capsys.readouterr().err



def test_prepare_classification_refuses_ambient_credentials_without_env_auth(tmp_path, monkeypatch, capsys):
    env_dir = tmp_path / "envs/dev"
    (env_dir / "data_access").mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'enable_classification = true\nuc_tables = ["catalog.schema.table"]\n'
    )
    (env_dir / "auth.auto.tfvars").write_text('databricks_workspace_host = "https://example.invalid"\n')
    spec = importlib.util.spec_from_file_location(
        "prepare_classification_ambient_refusal",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    clients = []
    monkeypatch.setattr(module, "WorkspaceClient", lambda **kwargs: clients.append(kwargs))
    monkeypatch.setenv("DATABRICKS_HOST", "https://ambient.example")
    monkeypatch.setenv("DATABRICKS_TOKEN", "ambient-token")
    monkeypatch.setattr(module.sys, "argv", ["prepare", str(env_dir), "--read-only"])

    assert module.main() == 1
    assert f"fill in {env_dir.resolve() / 'auth.auto.tfvars'}" in capsys.readouterr().err
    assert clients == []

def _run_prepare_with_remote(tmp_path, monkeypatch, remote, *, auto_tagging_line=""):
    env_dir = tmp_path / "envs" / "prod"
    (env_dir / "data_access").mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text(
        'enable_classification = true\nuc_tables = ["review_first.customers.records"]\n'
        + auto_tagging_line
    )
    (env_dir / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://example.invalid"\n'
        'databricks_client_id = "client"\ndatabricks_client_secret = "secret"\n'
    )
    spec = importlib.util.spec_from_file_location(
        f"prepare_classification_{tmp_path.name}",
        SHARED / "scripts/prepare_classification_config.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    monkeypatch.setattr(
        module,
        "WorkspaceClient",
        lambda **_: SimpleNamespace(
            data_classification=SimpleNamespace(
                get_catalog_config=lambda _name: remote
            )
        ),
    )
    monkeypatch.setattr(module.sys, "argv", ["prepare", str(env_dir)])
    return module.main(), env_dir


def test_legacy_explicit_false_refuses_before_overwriting_ui_auto_tagging(
    tmp_path, monkeypatch, capsys
):
    remote = SimpleNamespace(
        included_schemas=SimpleNamespace(names=["customers"]),
        auto_tag_configs=[{
            "classification_tag": "class.email_address",
            "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
        }],
    )
    rc, env_dir = _run_prepare_with_remote(
        tmp_path, monkeypatch, remote, auto_tagging_line="enable_auto_tagging = false\n"
    )
    assert rc == 1
    assert not (env_dir / "data_access/classification.auto.tfvars").exists()
    assert (
        "auto-tagging is on in the UI but envs/prod/env.auto.tfvars sets "
        "enable_auto_tagging = false; delete that line to keep the UI setting, "
        "or pass ALLOW_DISABLE_AUTO_TAGGING=1 to really turn it off"
        in capsys.readouterr().err
    )


@pytest.mark.parametrize("quoted_value", ["false", "true"])
def test_quoted_auto_tagging_boolean_is_rejected_before_writing_tfvars(
    tmp_path, monkeypatch, capsys, quoted_value
):
    remote = SimpleNamespace(
        included_schemas=SimpleNamespace(names=["customers"]),
        auto_tag_configs=[{
            "classification_tag": "class.email_address",
            "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
        }],
    )
    rc, env_dir = _run_prepare_with_remote(
        tmp_path,
        monkeypatch,
        remote,
        auto_tagging_line=f'enable_auto_tagging = "{quoted_value}"\n',
    )
    assert rc == 1
    assert not (env_dir / "data_access/classification.auto.tfvars").exists()
    assert (
        "enable_auto_tagging must be true, false, or omitted (do not quote it)"
        in capsys.readouterr().err
    )


def test_explicit_false_override_allows_intentional_disable(tmp_path, monkeypatch):
    remote = SimpleNamespace(
        included_schemas=SimpleNamespace(names=["customers"]),
        auto_tag_configs=[{
            "classification_tag": "class.email_address",
            "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
        }],
    )
    monkeypatch.setenv("ALLOW_DISABLE_AUTO_TAGGING", "1")
    rc, env_dir = _run_prepare_with_remote(
        tmp_path, monkeypatch, remote, auto_tagging_line="enable_auto_tagging = false\n"
    )
    assert rc == 0
    assert (env_dir / "data_access/classification.auto.tfvars").exists()


def test_unknown_remote_auto_tag_mode_fails_closed(tmp_path, monkeypatch, capsys):
    remote = SimpleNamespace(
        included_schemas=SimpleNamespace(names=["customers"]),
        auto_tag_configs=[{
            "classification_tag": "class.future_type",
            "auto_tagging_mode": None,
        }],
    )
    rc, env_dir = _run_prepare_with_remote(tmp_path, monkeypatch, remote)
    assert rc == 1
    assert not (env_dir / "data_access/classification.auto.tfvars").exists()
    assert "unparseable classification_tag or auto_tagging_mode" in capsys.readouterr().err


def _seed_classification_state(path: Path, auto_tags: list[dict[str, str]]) -> None:
    path.write_text(json.dumps({
        "version": 4,
        "terraform_version": "1.11.4",
        "serial": 1,
        "lineage": "classification-seed",
        "outputs": {},
        "resources": [{
            "module": "module.data_access",
            "mode": "managed",
            "type": "databricks_data_classification_catalog_config",
            "name": "classification",
            "provider": 'provider["registry.terraform.io/databricks/databricks"].workspace',
            "instances": [{
                "index_key": "review_first",
                "schema_version": 0,
                "attributes": {
                    "name": "catalogs/review_first/config",
                    "parent": "catalogs/review_first",
                    "included_schemas": {"names": ["customers"]},
                    "auto_tag_configs": auto_tags,
                    "provider_config": None,
                },
            }],
        }],
    }))


def test_real_plan_preserves_imported_ui_auto_tags_and_order(tmp_path):
    auto_tags = [
        {
            "classification_tag": "class.phone_number",
            "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
        },
        {
            "classification_tag": "class.email_address",
            "auto_tagging_mode": "AUTO_TAGGING_ENABLED",
        },
    ]
    layer = tmp_path / "envs/prod/data_access"
    layer.mkdir(parents=True)
    (layer / "masking_functions.sql").write_text("SELECT 1;\n")
    state = layer / "terraform.tfstate"
    _seed_classification_state(state, auto_tags)
    root = shared_copy(tmp_path) / "roots/data_access"
    env = tf_env(tmp_path)
    skip_if_providers_unavailable(
        tf(root, "init", "-input=false", f"-backend-config=path={state}", env=env)
    )
    var_args = [
        f"-var=env_dir={layer}",
        "-var=databricks_account_id=account",
        "-var=databricks_client_id=sp",
        "-var=databricks_client_secret=secret",
        "-var=databricks_workspace_host=https://example.invalid",
        '-var=uc_tables=["review_first.customers.records"]',
        "-var=enable_classification=true",
        '-var=classification_existing_schemas={review_first=["customers"]}',
        f"-var=classification_existing_auto_tag_configs={json.dumps({'review_first': auto_tags})}",
        "-var=sql_warehouse_id=warehouse",
    ]
    plan_file = layer / "plan.bin"
    plan = tf(
        root, "plan", "-refresh=false", "-lock=false", "-input=false", "-no-color",
        f"-out={plan_file}", *var_args, env=env,
    )
    assert plan.returncode == 0, plan.stdout + plan.stderr
    shown = tf(root, "show", "-json", str(plan_file), env=env)
    assert shown.returncode == 0, shown.stderr
    changes = {
        change["address"]: change["change"]["actions"]
        for change in json.loads(shown.stdout)["resource_changes"]
    }
    address = 'module.data_access.databricks_data_classification_catalog_config.classification["review_first"]'
    assert changes[address] == ["no-op"]
