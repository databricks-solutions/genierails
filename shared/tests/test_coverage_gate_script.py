"""scripts/coverage_gate.py: the data_access coverage gate Terraform enforces.

Unit tests use a stub layer runner (terraform console) and a stub validator.
The real-Terraform tests at the bottom drive the real layer runner and
`terraform plan` (offline: mock credentials, no state refresh) to show a raw
single-layer run can't grant business SELECT without a current pass.
"""

import base64
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from tests import script_stubs

SHARED = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SHARED))

from scripts import coverage_gate as cg  # noqa: E402
from tests.terraform_helpers import shared_copy, tf, tf_env, tf_init  # noqa: E402


def _legacy(text: str) -> str:
    """Env config with no governance_mode was legacy before deterministic became the default."""
    return text if "governance_mode" in text else 'governance_mode = "legacy"\n' + text

RUNNER = SHARED / "scripts" / "terraform_layer.sh"
# What Terraform runs from: live_like_env points this (and RUNNER) at a copy,
# so real roots never get a lock file or state written by a test.
TF_SHARED = SHARED
TABLE = "cat.sch.customers"


def _encoded(inputs: dict) -> str:
    return base64.b64encode(json.dumps(inputs).encode()).decode()


def _inputs(**overrides):
    inputs = {
        "fingerprint": "fp-1",
        "grant_tables": [TABLE],
        "acknowledged_columns": [],
    }
    inputs.update(overrides)
    return inputs


@pytest.fixture
def env_dir(tmp_path):
    env = tmp_path / "prod"
    (env / "data_access").mkdir(parents=True)
    (env / "data_access" / "abac.auto.tfvars").write_text("tag_assignments = []\n")
    (env / "data_access" / "masking_functions.sql").write_text("-- masks\n")
    (env / "env.auto.tfvars").write_text(_legacy(f'uc_tables = ["{TABLE}"]\n'))
    (env / "auth.auto.tfvars").write_text('databricks_workspace_host = "https://example.invalid"\n')
    (env / "data_access" / "auth.auto.tfvars").symlink_to("../auth.auto.tfvars")
    (env / "data_access" / "env.auto.tfvars").symlink_to("../env.auto.tfvars")
    _record_refresh(env)
    return env


def _record_refresh(env, mode="ddl"):
    """What derive_assignments.py writes after re-reading live UC."""
    (env / "generated").mkdir(exist_ok=True)
    cg.write_refresh_record(
        env / cg.REFRESH_RELPATH, mode=mode, ddl_path=env / "ddl" / "_fetched.sql",
        config_path=env / "data_access" / "abac.auto.tfvars" if mode == "full" else None,
    )


@pytest.fixture
def stub_runner(tmp_path):
    """Runner answering `console` with the queued inputs (last one repeats)."""
    queue = tmp_path / "console-queue"
    log = tmp_path / "runner.log"
    runner = tmp_path / "runner"
    runner.write_text(
        "#!/bin/sh\n"
        f'printf "%s|%s\\n" "$LAYER_ENV_DIR" "$*" >> "{log}"\n'
        'echo "+ terraform init (stub)"\n'
        f'first=$(head -n 1 "{queue}")\n'
        f'if [ "$(wc -l < "{queue}")" -gt 1 ]; then tail -n +2 "{queue}" > "{queue}.next"; mv "{queue}.next" "{queue}"; fi\n'
        'echo "+ terraform console"\n'
        'echo "$first"\n'
    )
    runner.chmod(0o755)

    def queue_inputs(*answers):
        queue.write_text("".join(f'"{_encoded(a)}"\n' for a in answers))
        return runner, log

    return queue_inputs


@pytest.fixture
def stub_validator(tmp_path, monkeypatch):
    record = tmp_path / "validator.json"
    validator = tmp_path / "validator.py"

    def configure(rc):
        validator.write_text(
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "context = json.load(open(args[args.index('--exposure-context') + 1]))\n"
            f"json.dump({{'args': args, 'context': context}}, open({str(record)!r}, 'w'))\n"
            f"raise SystemExit({rc})\n"
        )
        monkeypatch.setattr(cg, "VALIDATOR", validator)
        return record

    return configure


def _gate_file(env_dir):
    return env_dir / "data_access" / ".coverage_gate.json"


def _state(env_dir, tables):
    auth = cg._load_tfvars(env_dir / "data_access" / "auth.auto.tfvars")
    binding = cg.deployment_binding(auth)
    (env_dir / "data_access" / "terraform.tfstate").write_text(json.dumps({
        "version": 4,
        "outputs": {"coverage_gate": {
            "value": {"deployment_binding": binding},
            "type": ["object", {"deployment_binding": "string"}],
            "sensitive": False,
        }},
        "resources": [{
            "module": "module.data_access", "mode": "managed",
            "type": "databricks_grant", "name": "table_access",
            "instances": [{"index_key": f"{t}|analysts"} for t in tables],
        }],
    }))


# ── needs-derive ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "env, flags, generated, expected",
    [
        ("enable_classification = true\n", "", True, "full"),
        # The retired flag is ignored either way, in the file or in -var flags:
        # false no longer skips the live refresh the gate rests on.
        ("business_access_enabled = true\nenable_classification = true\n", "", True, "full"),
        ("business_access_enabled = false\nenable_classification = true\n", "", True, "full"),
        ("enable_classification = true\n", "-var=business_access_enabled=true", True, "full"),
        ("enable_classification = true\n", "-var business_access_enabled=false", True, "full"),
        ("business_access_enabled = true\nenable_classification = true\n",
         "-var=business_access_enabled=false", True, "full"),
        # Without native classification the gate still re-reads the DDL.
        ("", "", True, "ddl"),
        ("business_access_enabled = false\n", "", True, "ddl"),
        # Only the split data_access config: nothing to derive tags into.
        ("enable_classification = true\n", "", False, "ddl"),
    ],
)
def test_live_refresh_mode_before_a_gated_plan(tmp_path, env, flags, generated, expected):
    (tmp_path / "env.auto.tfvars").write_text(_legacy(env))
    (tmp_path / "data_access").mkdir()
    (tmp_path / "data_access" / "abac.auto.tfvars").write_text("tag_assignments = []\n")
    if generated:
        (tmp_path / "generated").mkdir()
        (tmp_path / "generated" / "abac.auto.tfvars").write_text("tag_assignments = []\n")
    assert cg.needs_derive(tmp_path, flags)[0] == expected


@pytest.mark.parametrize("env", ["", "enable_classification = true\n", "business_access_enabled = true\n"])
def test_no_live_refresh_without_any_governance_config(tmp_path, env):
    # Genie-only envs have nothing the gate could grant through.
    (tmp_path / "env.auto.tfvars").write_text(_legacy(env))
    assert cg.needs_derive(tmp_path, "")[0] == "none"


def test_needs_derive_cli_accepts_the_flags_make_passes(tmp_path, capsys):
    (tmp_path / "env.auto.tfvars").write_text(_legacy("enable_classification = true\n"))
    (tmp_path / "generated").mkdir()
    (tmp_path / "generated" / "abac.auto.tfvars").write_text("tag_assignments = []\n")
    assert cg.main(["needs-derive", "--env-dir", str(tmp_path),
                    "--apply-flags=-var=business_access_enabled=true"]) == 0
    assert capsys.readouterr().out == "full\n"


def test_needs_derive_fails_on_unparseable_env(tmp_path):
    (tmp_path / "env.auto.tfvars").write_text(_legacy("business_access_enabled = = true\n"))
    assert cg.main(["needs-derive", "--env-dir", str(tmp_path)]) == 2


def test_console_gets_only_variable_flags():
    assert cg.console_flags(
        "-var=business_access_enabled=true -parallelism=1 -target=x -var-file=a.tfvars -var k=v"
    ) == ["-var=business_access_enabled=true", "-var-file=a.tfvars", "-var", "k=v"]


# ── granted tables ────────────────────────────────────────────────────────────


def test_no_state_means_nothing_is_granted(env_dir):
    assert cg.granted_tables(env_dir / "data_access") == set()


def test_granted_tables_come_from_table_access_instances(env_dir):
    _state(env_dir, [TABLE, "Cat.Sch.Orders"])
    assert cg.granted_tables(env_dir / "data_access") == {TABLE, "cat.sch.orders"}


def test_deployment_binding_matches_terraform_jsonencode_golden_vector():
    # Produced by Terraform 1.11.4 from roots/data_access's exact expression.
    assert cg.deployment_binding({
        "databricks_workspace_host": " HTTPS://EXAMPLE.COM/<&>// ",
        "databricks_workspace_id": " 123 ",
    }) == "af6da7a8afa9328108d1c0ff9042a2e7e40e2d42b9cc1524db79f7b3db9a989a"


def test_granted_tables_excludes_tainted_deposed_and_foreign_binding(env_dir):
    _state(env_dir, [TABLE])
    path = env_dir / "data_access" / "terraform.tfstate"
    state = json.loads(path.read_text())
    instances = state["resources"][0]["instances"]
    instances += [
        {"index_key": "cat.sch.tainted|analysts", "status": "tainted"},
        {"index_key": "cat.sch.deposed|analysts", "deposed": "deadbeef"},
    ]
    path.write_text(json.dumps(state))
    assert cg.granted_tables(env_dir / "data_access") == {TABLE}

    state["outputs"]["coverage_gate"]["value"]["deployment_binding"] = "copied-state"
    path.write_text(json.dumps(state))
    assert cg.granted_tables(env_dir / "data_access") == set()


def test_granted_tables_requires_deployment_binding_for_legacy_state(env_dir):
    _state(env_dir, [TABLE])
    path = env_dir / "data_access" / "terraform.tfstate"
    state = json.loads(path.read_text())
    state.pop("outputs")
    path.write_text(json.dumps(state))
    assert cg.granted_tables(env_dir / "data_access") == set()


def test_unreadable_state_fails_closed(env_dir):
    (env_dir / "data_access" / "terraform.tfstate").write_text("{truncated")
    with pytest.raises(cg.GateError, match="cannot read data_access state"):
        cg.granted_tables(env_dir / "data_access")


# ── run ───────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("flags", ["", "-var=business_access_enabled=false"])
def test_gate_always_runs_and_the_retired_flag_cannot_skip_it(env_dir, stub_runner, stub_validator, flags):
    (env_dir / "env.auto.tfvars").write_text(_legacy(f'uc_tables = ["{TABLE}"]\nbusiness_access_enabled = false\n'))
    runner, _log = stub_runner(_inputs())
    record = stub_validator(1)
    assert cg.run_gate(env_dir, "prod", runner, flags, False) == 1
    assert record.exists()
    assert json.loads(_gate_file(env_dir).read_text())["status"] == "fail"


def test_missing_data_access_config_skips(tmp_path, stub_runner):
    runner, log = stub_runner(_inputs())
    assert cg.run_gate(tmp_path, "prod", runner, "", False) == 0
    assert not log.exists()


def test_pass_records_terraforms_fingerprint_and_first_exposure(env_dir, stub_runner, stub_validator):
    _state(env_dir, ["cat.sch.orders"])
    runner, log = stub_runner(_inputs(
        grant_tables=[TABLE, "cat.sch.orders"], acknowledged_columns=["cat.sch.customers.nickname"],
    ))
    record = stub_validator(0)
    flags = "-var=business_access_enabled=true -parallelism=1"
    assert cg.run_gate(env_dir, "prod", runner, flags, False) == 0

    gate = json.loads(_gate_file(env_dir).read_text())
    assert gate["status"] == "pass"
    assert gate["fingerprint"] == "fp-1"
    refresh = json.loads((env_dir / cg.REFRESH_RELPATH).read_text())
    assert gate["refreshed_at"] == refresh["refreshed_at"]
    assert gate["first_exposure_tables"] == [TABLE]
    assert gate["granted_tables"] == ["cat.sch.orders"]
    seen = json.loads(record.read_text())
    assert seen["context"]["first_exposure_tables"] == [TABLE]
    assert seen["context"]["acknowledged_columns"] == ["cat.sch.customers.nickname"]
    assert seen["context"]["acknowledge_file"] == str(env_dir / "env.auto.tfvars")
    assert seen["args"][:2] == ["--coverage-gate", str(env_dir / "data_access" / "abac.auto.tfvars")]
    assert str(env_dir / "ddl" / "_fetched.sql") in seen["args"]
    # Both console reads use the apply's -var flags (and only those).
    calls = log.read_text().splitlines()
    assert calls == [f"{env_dir / 'data_access'}|data_access prod console -var=business_access_enabled=true"] * 2


def test_the_validator_gets_the_live_refreshs_column_classes(env_dir, stub_runner, stub_validator):
    classes = {"cat.sch.notes.free_text": ["phone_number", "email_address"]}
    cg.write_refresh_record(env_dir / cg.REFRESH_RELPATH, mode="full", ddl_path=env_dir / "ddl" / "_fetched.sql",
                            config_path=env_dir / "data_access" / "abac.auto.tfvars", column_classes=classes)
    assert cg.refresh_column_classes(env_dir) == {"cat.sch.notes.free_text": ["email_address", "phone_number"]}
    runner, _log = stub_runner(_inputs())
    record = stub_validator(0)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == 0
    assert json.loads(record.read_text())["context"]["column_classes"] == {
        "cat.sch.notes.free_text": ["email_address", "phone_number"]}
    # No classes recorded (a ddl-only refresh, or an unreadable record): none passed.
    _record_refresh(env_dir)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == 0
    assert json.loads(record.read_text())["context"]["column_classes"] == {}
    (env_dir / cg.REFRESH_RELPATH).write_text("{truncated")
    assert cg.refresh_column_classes(env_dir) == {}


def test_validation_failure_records_a_failed_gate(env_dir, stub_runner, stub_validator):
    runner, _log = stub_runner(_inputs())
    stub_validator(1)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == 1
    gate = json.loads(_gate_file(env_dir).read_text())
    assert gate["status"] == "fail"
    assert gate["fingerprint"] == "fp-1"


def test_inputs_changing_during_the_gate_fail_it(env_dir, stub_runner, stub_validator):
    runner, _log = stub_runner(_inputs(), _inputs(fingerprint="fp-2"))
    stub_validator(0)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == 1
    gate = json.loads(_gate_file(env_dir).read_text())
    assert gate["status"] == "fail"
    assert gate["reason"] == "inputs changed while the coverage check ran"


def test_console_timeout_kills_process_group_and_invalidates_gate(env_dir, tmp_path, monkeypatch):
    child_pid = tmp_path / "child.pid"
    runner = tmp_path / "slow-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"sleep 30 & echo $! > {child_pid!s}\n"
        "wait\n"
    )
    runner.chmod(0o755)
    _gate_file(env_dir).write_text(json.dumps({"status": "pass", "refreshed_at": "now"}))
    monkeypatch.setattr(cg, "SUBPROCESS_TIMEOUT", 1)
    with pytest.raises(cg.CommandTimeout, match="process group was killed"):
        cg.query_inputs(runner, "prod", env_dir / "data_access", [])
    gate = json.loads(_gate_file(env_dir).read_text())
    assert gate["status"] == "fail"
    assert "refreshed_at" not in gate
    pid = int(child_pid.read_text())
    status = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], text=True,
                            capture_output=True).stdout.strip()
    assert not status or status.startswith("Z")


def test_validator_timeout_records_failed_gate(env_dir, stub_runner, tmp_path, monkeypatch):
    runner, _log = stub_runner(_inputs())
    validator = tmp_path / "slow-validator.py"
    validator.write_text("import time\ntime.sleep(30)\n")
    # Isolate the validator timeout: the same short global timeout must not
    # race the unrelated console fixture on a loaded test host.
    monkeypatch.setattr(cg, "query_inputs", lambda *_args, **_kwargs: _inputs())
    monkeypatch.setattr(cg, "VALIDATOR", validator)
    monkeypatch.setattr(cg, "SUBPROCESS_TIMEOUT", 1)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == 1
    gate = json.loads(_gate_file(env_dir).read_text())
    assert gate["status"] == "fail"
    assert "coverage validator timed out" in gate["reason"]


@pytest.mark.parametrize("invalid", ["nan", "inf", "-inf", "0", "-1", "not-a-number"])
def test_bounded_runner_rejects_non_finite_and_non_positive_timeouts(tmp_path, monkeypatch, invalid):
    marker = tmp_path / "ran"
    monkeypatch.setattr(cg, "SUBPROCESS_TIMEOUT", invalid)
    with pytest.raises(cg.GateError, match="must be a positive number"):
        cg._run_bounded(["touch", str(marker)], label="test command")
    assert not marker.exists()


def test_sigterm_kills_bounded_runner_process_group(tmp_path):
    child_pid = tmp_path / "child.pid"
    runner = tmp_path / "slow-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"sleep 30 & echo $! > {child_pid!s}\n"
        "wait\n"
    )
    runner.chmod(0o755)
    driver = tmp_path / "driver.py"
    driver.write_text(
        "from scripts import coverage_gate as cg\n"
        f"cg._run_bounded([{str(runner)!r}], label='TERM test')\n"
    )
    process = subprocess.Popen(
        [sys.executable, str(driver)],
        env={**os.environ, "PYTHONPATH": str(SHARED)},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    for _ in range(200):
        if child_pid.exists():
            break
        time.sleep(0.01)
    assert child_pid.exists()
    process.terminate()
    stdout, stderr = process.communicate(timeout=5)
    assert process.returncode == 143, stdout + stderr
    pid = int(child_pid.read_text())
    status = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], text=True,
                            capture_output=True).stdout.strip()
    assert not status or status.startswith("Z")


def test_pass_requires_a_live_refresh(env_dir, stub_runner, stub_validator):
    (env_dir / cg.REFRESH_RELPATH).unlink()
    runner, _log = stub_runner(_inputs())
    stub_validator(0)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == 1
    gate = json.loads(_gate_file(env_dir).read_text())
    assert gate["status"] == "fail"
    assert "no live refresh" in gate["reason"]
    assert "refreshed_at" not in gate


def test_refresh_must_match_the_ddl_being_gated(env_dir):
    (env_dir / "ddl").mkdir()
    (env_dir / "ddl" / "_fetched.sql").write_text("CREATE TABLE cat.sch.customers (\n  id BIGINT\n);\n")
    _record_refresh(env_dir)
    tfvars = env_dir / "data_access" / "abac.auto.tfvars"
    assert cg.live_refresh(env_dir, tfvars)[0] is not None
    # A DDL snapshot nobody re-read from UC (edited, copied, stale) is not live.
    (env_dir / "ddl" / "_fetched.sql").write_text("CREATE TABLE cat.sch.customers (\n  ssn STRING\n);\n")
    refreshed_at, reason = cg.live_refresh(env_dir, tfvars)
    assert refreshed_at is None
    assert "changed since the last live refresh" in reason


def test_full_refresh_must_match_the_split_tags(env_dir):
    tfvars = env_dir / "data_access" / "abac.auto.tfvars"
    tfvars.write_text(
        'tag_assignments = [{ entity_type = "columns", entity_name = "cat.sch.customers.email", '
        'tag_key = "gr_treatment", tag_value = "email_partial" }]\n'
    )
    _record_refresh(env_dir, mode="full")
    assert cg.live_refresh(env_dir, tfvars) == (
        json.loads((env_dir / cg.REFRESH_RELPATH).read_text())["refreshed_at"], "full",
    )
    # A live class.* tag changed (or the split predates the refresh).
    tfvars.write_text("tag_assignments = []\n")
    refreshed_at, reason = cg.live_refresh(env_dir, tfvars)
    assert refreshed_at is None
    assert "tag_assignments don't match the last live refresh" in reason


@pytest.mark.parametrize("record", ["{truncated", '{"mode": "full"}', '{"mode": "later", "refreshed_at": "2026-01-01T00:00:00Z"}',
                                    '{"mode": "ddl", "refreshed_at": "yesterday"}'])
def test_malformed_refresh_records_fail_closed(env_dir, record):
    (env_dir / cg.REFRESH_RELPATH).write_text(record)
    assert cg.live_refresh(env_dir, env_dir / "data_access" / "abac.auto.tfvars")[0] is None


def test_console_errors_fail_the_gate(env_dir, tmp_path):
    runner = tmp_path / "broken-runner"
    runner.write_text("#!/bin/sh\necho 'Error: Invalid value' >&2\nexit 1\n")
    runner.chmod(0o755)
    code = cg.main(["run", "--env-dir", str(env_dir), "--env-name", "prod", "--runner", str(runner)])
    assert code == 2
    assert not _gate_file(env_dir).exists()


def test_garbled_console_output_fails_the_gate(env_dir, tmp_path):
    runner = tmp_path / "chatty-runner"
    runner.write_text("#!/bin/sh\necho '(known after apply)'\n")
    runner.chmod(0o755)
    with pytest.raises(cg.GateError, match="unexpected terraform console output"):
        cg.query_inputs(runner, "prod", env_dir / "data_access", [])


# ── Makefile wiring ───────────────────────────────────────────────────────────


def _dry_run(target, *args):
    env = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL")}
    result = subprocess.run(
        ["make", "-n", target, *args], cwd=SHARED.parent / "aws",
        text=True, capture_output=True, env=env,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


@pytest.mark.parametrize("target", ["apply", "apply-governance"])
def test_apply_paths_derive_before_promote_unless_already_derived(target):
    recipe = _dry_run(target, "ENV=dev")
    assert recipe.index("_derive-before-exposure") < recipe.index(" promote ENV=")
    # Same-env promote, whatever DEST_ENV/SOURCE_ENV the shell exports.
    assert 'SOURCE_ENV="dev"' in recipe and "DEST_ENV= DEST_ENV_DIR= DEST_CATALOG_MAP=" in recipe
    # Only a one-time token from a caller that already derived skips it; no variable does.
    assert 'exposure_token.py" consume --env-dir' in recipe
    assert _dry_run(target, "ENV=dev", "_EXPOSURE_DERIVED=1") == recipe


def test_data_access_layer_gates_before_plan_and_apply():
    source = (SHARED / "Makefile.shared").read_text()
    for target, command in (("_apply-layer:", "apply -parallelism=1"), ("_plan-layer:", '"$$target_env" plan')):
        body = source[source.index(target):]
        body = body[:body.index("\n\n")]
        assert body.index("$(_COVERAGE_GATE) run") < body.index(command), target
    apply_layer = source[source.index("_apply-layer:"):]
    assert '--apply-flags="$$apply_flags"' in apply_layer[:apply_layer.index("\n\n")]


# ── real Terraform: a raw single-layer run can't bypass the gate ─────────────

needs_terraform = pytest.mark.skipif(shutil.which("terraform") is None, reason="terraform not installed")

ACCOUNT_ABAC = """
groups = { analysts = {} }
tag_policies = [
  { key = "gr_treatment", description = "treatments", values = ["email_partial"] },
]
"""

DATA_ACCESS_ABAC = f"""
groups = {{ analysts = {{}} }}
tag_assignments = [
  {{ entity_type = "columns", entity_name = "{TABLE}.email", tag_key = "gr_treatment", tag_value = "email_partial" }},
]
fgac_policies = [
  {{
    name             = "gr_mask_cat_email_partial"
    policy_type      = "POLICY_TYPE_COLUMN_MASK"
    catalog          = "cat"
    to_principals    = ["analysts"]
    comment          = "GenieRails treatment email_partial"
    match_condition  = "hasTagValue('gr_treatment', 'email_partial')"
    match_alias      = "gr_treatment_email_partial"
    function_name    = "mask_email"
    function_catalog = "cat"
    function_schema  = "sch"
  }},
]
"""

DDL = f"CREATE TABLE {TABLE} (\n  id BIGINT,\n  email STRING\n);\n"


@pytest.fixture(scope="module")
def plugin_cache(tmp_path_factory):
    return tmp_path_factory.mktemp("tf-plugin-cache")


@pytest.fixture
def live_like_env(tmp_path, plugin_cache, monkeypatch):
    envs = tmp_path / "aws" / "envs"
    env = envs / "prod"
    layer = env / "data_access"
    layer.mkdir(parents=True)
    (envs / "account").mkdir()
    (envs / "account" / "abac.auto.tfvars").write_text(ACCOUNT_ABAC)
    (env / "ddl").mkdir()
    (env / "ddl" / "_fetched.sql").write_text(DDL)
    (env / "auth.auto.tfvars").write_text(
        'databricks_account_id = "account"\n'
        'databricks_client_id = "service-principal"\n'
        'databricks_client_secret = "not-a-secret"\n'
        'databricks_workspace_id = "123"\n'
        'databricks_workspace_host = "https://example.invalid"\n'
    )
    (env / "env.auto.tfvars").write_text(
        _legacy(f'uc_tables = ["{TABLE}"]\nsql_warehouse_id = "warehouse"\nbusiness_access_enabled = true\n')
    )
    os.symlink("../auth.auto.tfvars", layer / "auth.auto.tfvars")
    os.symlink("../env.auto.tfvars", layer / "env.auto.tfvars")
    (layer / "abac.auto.tfvars").write_text(DATA_ACCESS_ABAC)
    (layer / "masking_functions.sql").write_text(
        "CREATE OR REPLACE FUNCTION mask_email(email STRING)\nRETURNS STRING\nRETURN '***';\n"
    )
    monkeypatch.setenv("TF_PLUGIN_CACHE_DIR", str(plugin_cache))
    monkeypatch.setenv("TF_IN_AUTOMATION", "1")
    copy = shared_copy(tmp_path)
    monkeypatch.setattr(sys.modules[__name__], "TF_SHARED", copy)
    monkeypatch.setattr(sys.modules[__name__], "RUNNER", copy / "scripts" / "terraform_layer.sh")
    _record_refresh(env)
    return env


def _raw_plan(env, *flags):
    """terraform_layer.sh directly, the way a user would bypass make."""
    return subprocess.run(
        [str(RUNNER), "data_access", "prod", "plan", "-refresh=false", "-lock=false",
         "-input=false", "-no-color", *flags],
        env={**os.environ, "LAYER_ENV_DIR": str(env / "data_access")},
        text=True, capture_output=True,
    )


def _gate(env, *flags):
    return subprocess.run(
        [sys.executable, str(TF_SHARED / "scripts" / "coverage_gate.py"), "run",
         "--env-dir", str(env), "--env-name", "prod", *flags],
        text=True, capture_output=True,
    )


@needs_terraform
def _withheld(plan, status):
    """A raw plan without a current pass: it succeeds, withholding the grant."""
    output = plan.stdout + plan.stderr
    assert plan.returncode == 0, output
    assert f'table_access["{TABLE}|analysts"] will be created' not in output
    assert f"Coverage check {status}" in output
    assert f"New business SELECT withheld: {TABLE}|analysts" in " ".join(output.split())
    return True


def test_raw_layer_plan_cannot_grant_without_a_current_pass(live_like_env):
    env = live_like_env
    assert _withheld(_raw_plan(env), "missing")

    gated = _gate(env)
    assert gated.returncode == 0, gated.stdout + gated.stderr
    result = json.loads(_gate_file(env).read_text())
    assert result["status"] == "pass"
    assert result["first_exposure_tables"] == [TABLE]
    planned = _raw_plan(env)
    assert planned.returncode == 0, planned.stdout + planned.stderr
    assert f'databricks_grant.table_access["{TABLE}|analysts"] will be created' in planned.stdout

    # -var overrides change what Terraform would apply, so the pass is stale.
    assert _withheld(_raw_plan(env, "-var=tag_assignments=[]"), "stale")

    # So does editing the config after the gate.
    abac = env / "data_access" / "abac.auto.tfvars"
    abac.write_text(DATA_ACCESS_ABAC.replace("email_partial\" }", "email_partial\" }") + "\n# comment only\n")
    assert _raw_plan(env).returncode == 0, "a comment-only edit must not invalidate the gate"
    abac.write_text(DATA_ACCESS_ABAC.replace('to_principals    = ["analysts"]', "to_principals    = []"))
    assert _withheld(_raw_plan(env), "stale")


@needs_terraform
def test_first_exposure_failure_blocks_the_plan_until_acknowledged(live_like_env):
    env = live_like_env
    (env / "ddl" / "_fetched.sql").write_text(DDL.replace("email STRING", "email STRING,\n  ssn STRING"))
    _record_refresh(env)  # the live refresh read the new column
    failed = _gate(env)
    # Nothing is granted yet, so nothing is weakened: the gate lets the apply
    # run, withholding the first grant.
    assert failed.returncode == 0
    assert f"1 new SELECT grant(s) are withheld ({TABLE}|analysts)" in failed.stderr
    assert "first exposure blocked" in failed.stdout
    assert f"{TABLE}.ssn (looks like: ssn)" in failed.stdout
    assert json.loads(_gate_file(env).read_text())["status"] == "fail"
    assert _withheld(_raw_plan(env), "failed")

    with (env / "env.auto.tfvars").open("a") as handle:
        handle.write(f'coverage_acknowledged_columns = ["{TABLE}.ssn"]\n')
    # The acknowledgement is itself a gate input: the failed result is now
    # stale, and the re-run passes.
    assert _withheld(_raw_plan(env), "stale")
    acknowledged = _gate(env)
    assert acknowledged.returncode == 0, acknowledged.stdout + acknowledged.stderr
    granted = _raw_plan(env)
    assert granted.returncode == 0, granted.stdout + granted.stderr
    assert f'table_access["{TABLE}|analysts"] will be created' in granted.stdout


@needs_terraform
@pytest.mark.parametrize("how", ["tainted", "deposed", "copied", "pre_binding"])
def test_tainted_or_copied_state_keeps_the_table_a_blocking_first_exposure(live_like_env, how):
    """Only a current grant this deployment applied makes a table "already
    granted"; anything else must not turn the first-exposure block into the
    non-blocking warning, so it can never yield a pass."""
    env = live_like_env
    (env / "ddl" / "_fetched.sql").write_text(DDL.replace("email STRING", "email STRING,\n  ssn STRING"))
    _record_refresh(env)  # the live refresh read the new, untagged column
    _state(env, [TABLE])
    path = env / "data_access" / "terraform.tfstate"
    state = json.loads(path.read_text())
    instance = state["resources"][0]["instances"][0]
    if how == "tainted":
        instance["status"] = "tainted"
    elif how == "deposed":
        instance["deposed"] = "deadbeef"
    elif how == "copied":  # recorded for another workspace
        state["outputs"]["coverage_gate"]["value"]["deployment_binding"] = "another-deployment"
    else:
        state.pop("outputs")
    path.write_text(json.dumps(state))

    gated = _gate(env, "--verbose")
    result = json.loads(_gate_file(env).read_text())
    assert result["status"] == "fail", gated.stdout + gated.stderr
    assert result["first_exposure_tables"] == [TABLE]
    assert "first exposure blocked" in gated.stdout
    assert f"{TABLE}.ssn (looks like: ssn)" in gated.stdout
    # Nothing is in place for this deployment, so nothing is weakened: the
    # apply may run, but the grant is withheld (never a pass).
    assert "1 new SELECT grant(s) are withheld" in gated.stderr
    assert _withheld(_raw_plan(env), "failed")


@needs_terraform
def test_already_granted_table_keeps_the_warning(live_like_env):
    env = live_like_env
    (env / "ddl" / "_fetched.sql").write_text(DDL.replace("email STRING", "email STRING,\n  ssn STRING"))
    _record_refresh(env)  # the live refresh read the new column
    _state(env, [TABLE])
    granted = _gate(env, "--verbose")
    assert granted.returncode == 0, granted.stdout + granted.stderr
    assert "COVERAGE CHECK (non-blocking)" in granted.stdout
    assert f"{TABLE}.ssn" in granted.stdout
    assert json.loads(_gate_file(env).read_text())["first_exposure_tables"] == []


@needs_terraform
@pytest.mark.parametrize("flag", ["-var=business_access_enabled=false", "-var=business_access_enabled=true"])
def test_retired_flag_neither_skips_the_gate_nor_changes_the_grants(live_like_env, flag):
    # Real Terraform still accepts the deprecated -var (the env file here also
    # still sets it true, as released envs do) and ignores it: the gate runs,
    # and the plan grants exactly what the gate covers, false included.
    env = live_like_env
    gated = _gate(env, f"--apply-flags={flag}")
    assert gated.returncode == 0, gated.stdout + gated.stderr
    assert "not required" not in gated.stdout
    assert json.loads(_gate_file(env).read_text())["status"] == "pass"
    plan = _raw_plan(env, flag)
    assert plan.returncode == 0, plan.stdout + plan.stderr
    assert f'module.data_access.databricks_grant.table_access["{TABLE}|analysts"] will be created' in plan.stdout


def _apply_layer(env_dir, runner, apply_flags):
    env = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL", "APPLY_FLAGS")}
    return subprocess.run(
        ["make", "--no-print-directory", "_apply-layer", "LAYER=data_access", "TARGET_ENV=prod",
         f"LAYER_ENV_DIR={env_dir / 'data_access'}", f"ROOT_RUNNER={runner}",
         f"APPLY_FLAGS={apply_flags}", "IMPORT_EXISTING_SCRIPT=true"],
        cwd=SHARED.parent / "aws", text=True, capture_output=True, env=env,
    )


def test_make_never_applies_data_access_when_the_gate_fails(env_dir, stub_runner):
    # Open gate; the bare fixture config fails validation.
    runner, log = stub_runner(_inputs())
    result = _apply_layer(env_dir, runner, "-var=business_access_enabled=true")
    assert result.returncode != 0
    assert "coverage check FAILED" in result.stderr
    calls = log.read_text().splitlines()
    assert calls and all(" console " in f" {call.split('|', 1)[1]} " for call in calls), calls
    assert json.loads(_gate_file(env_dir).read_text())["status"] == "fail"


def test_make_applies_data_access_after_the_gate(env_dir, stub_runner):
    # The bare fixture fails the gate, but adds no grant (needs_gate false).
    runner, log = stub_runner(_inputs(needs_gate=False))
    result = _apply_layer(env_dir, runner, "")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Proceeding because this change weakens the protection" in result.stderr
    commands = [call.split("|", 1)[1].split()[2] for call in log.read_text().splitlines()]
    assert commands[0] == "console"
    assert "apply" in commands


def test_ddl_change_reapplies_data_access_so_genie_sees_the_new_gate(env_dir, stub_runner):
    # The DDL is a gate input: if a DDL-only change skipped the apply, the gate
    # result would move on while the state keeps the old fingerprint, and the
    # workspace layer would block CAN_RUN with nothing left to apply.
    runner, log = stub_runner(_inputs(needs_gate=False))
    (env_dir / "ddl").mkdir()
    ddl = env_dir / "ddl" / "_fetched.sql"
    ddl.write_text("CREATE TABLE cat.sch.customers (\n  id BIGINT\n);\n")

    def applies():
        result = _apply_layer(env_dir, runner, "")
        assert result.returncode == 0, result.stdout + result.stderr
        return "inputs unchanged" not in result.stdout

    # An apply is only skipped once this deployment's state records a pass.
    binding = cg.deployment_binding(env_dir / "data_access")
    (env_dir / "data_access" / "terraform.tfstate").write_text(json.dumps(
        {"version": 4, "outputs": {"coverage_gate": {"value": {"status": "pass", "deployment_binding": binding}}},
         "resources": []}))
    assert applies()
    assert not applies()
    ddl.write_text("CREATE TABLE cat.sch.customers (\n  id BIGINT,\n  email STRING\n);\n")
    assert applies()


@needs_terraform
@pytest.mark.parametrize("config", [
    "roots/data_access", "roots/workspace", "modules/data_access", "modules/workspace",
    "modules/coverage_gate_check",
])
def test_terraform_test_suites_pass(config, tmp_path, plugin_cache):
    """The gate's Terraform-native tests (and the existing ones) stay green."""
    directory = shared_copy(tmp_path) / config
    env = tf_env(tmp_path, plugin_cache)
    tf_init(directory, env=env)
    result = tf(directory, "test", "-no-color", env=env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "0 failed" in result.stdout


# ── make plan re-reads live UC before it gates (review blocker 1) ────────────

FAKE_DERIVE = '''\
"""Stand-in for derive_assignments.py: "live UC" is the file $LIVE_DDL."""
import argparse, os, shutil, sys
from pathlib import Path
sys.path.insert(0, {shared!r})
from scripts.coverage_gate import write_refresh_record
parser = argparse.ArgumentParser()
for flag in ("--auth-file", "--env-file", "--config", "--write-ddl", "--refresh-record"):
    parser.add_argument(flag)
parser.add_argument("--ddl-only", action="store_true")
args = parser.parse_args()
with open(os.environ["DERIVE_LOG"], "a") as log:
    log.write(" ".join(sys.argv[1:]) + "\\n")
Path(args.refresh_record).unlink(missing_ok=True)
if os.environ.get("LIVE_UC_DOWN"):
    print("ERROR: Could not fetch DDL for the governed footprint", file=sys.stderr)
    raise SystemExit(1)
shutil.copy(os.environ["LIVE_DDL"], args.write_ddl)
write_refresh_record(Path(args.refresh_record), mode="ddl" if args.ddl_only else "full",
                     ddl_path=Path(args.write_ddl), config_path=None if args.ddl_only else Path(args.config))
'''


@pytest.fixture
def live_uc(live_like_env, tmp_path, monkeypatch):
    """make plan against live_like_env, with a scriptable live UC."""
    fake = tmp_path / "fake_derive.py"
    fake.write_text(FAKE_DERIVE.format(shared=str(SHARED)))
    live_ddl = tmp_path / "live.sql"
    live_ddl.write_text(DDL)
    monkeypatch.setenv("LIVE_DDL", str(live_ddl))
    monkeypatch.setenv("DERIVE_LOG", str(tmp_path / "derive.log"))
    cloud_root = live_like_env.parents[1]

    def plan():
        env = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL", "APPLY_FLAGS")}
        env["TF_CLI_ARGS_plan"] = "-no-color"
        return subprocess.run(
            ["make", "--no-print-directory", "plan", "ENV=prod", f"CLOUD_ROOT={cloud_root}",
             f"SHARED_ROOT={TF_SHARED}"],
            cwd=SHARED.parent / "aws", text=True, capture_output=True,
            env=_with_stubs(env, tmp_path, {"derive_assignments.py": script_stubs.python_file(fake)}),
        )

    return live_like_env, live_ddl, plan


@needs_terraform
def test_make_plan_refreshes_live_metadata_and_blocks_a_new_untagged_column(live_uc):
    env, live_ddl, plan = live_uc
    first = plan()
    assert first.returncode == 0, first.stdout + first.stderr
    assert "=== Refresh Live DDL (prod) ===" in first.stdout
    assert f'databricks_grant.table_access["{TABLE}|analysts"] will be created' in first.stdout
    passed = json.loads(_gate_file(env).read_text())
    assert passed["status"] == "pass" and passed["refreshed_at"]

    # Someone adds an untagged ssn column in UC. The local snapshot still
    # says email only, and it passed a moment ago.
    live_ddl.write_text(DDL.replace("email STRING", "email STRING,\n  ssn STRING"))
    second = plan()
    assert "first exposure blocked" in second.stdout
    assert f"{TABLE}.ssn (looks like: ssn)" in second.stdout
    # The plan still shows what an apply would do: nothing new is granted.
    assert f'databricks_grant.table_access["{TABLE}|analysts"] will be created' not in second.stdout
    assert "ssn STRING" in (env / "ddl" / "_fetched.sql").read_text()
    assert json.loads(_gate_file(env).read_text())["status"] == "fail"
    # ... and raw Terraform can't fall back on the earlier pass.
    assert _withheld(_raw_plan(env), "failed")


@needs_terraform
def test_failed_live_refresh_leaves_no_usable_pass(live_uc, monkeypatch):
    env, _live_ddl, plan = live_uc
    assert plan().returncode == 0
    assert _raw_plan(env).returncode == 0

    monkeypatch.setenv("LIVE_UC_DOWN", "1")
    down = plan()
    assert "Could not fetch DDL" in down.stderr
    # The plan still runs (a revoke must never wait on UC), granting nothing new.
    assert down.returncode == 0, down.stdout + down.stderr
    assert f'databricks_grant.table_access["{TABLE}|analysts"] will be created' not in down.stdout
    assert not (env / cg.REFRESH_RELPATH).exists()
    result = json.loads(_gate_file(env).read_text())
    assert result["status"] == "fail" and "refreshed_at" not in result
    assert _withheld(_raw_plan(env), "failed")


@needs_terraform
def test_gate_run_without_a_refresh_for_the_current_ddl_fails_closed(live_like_env):
    env = live_like_env
    # The DDL snapshot changes without anyone re-reading UC.
    (env / "ddl" / "_fetched.sql").write_text(DDL.replace("id BIGINT", "id BIGINT,\n  note STRING"))
    gated = _gate(env)
    assert gated.returncode == 0  # it withholds the first grant
    assert "changed since the last live refresh" in gated.stderr
    assert "new SELECT grant(s) are withheld" in gated.stderr
    assert json.loads(_gate_file(env).read_text())["status"] == "fail"


# ── Genie CAN_RUN needs the space's grants in data_access state (blocker 2) ──

_WS_STATE = (
    'jsonencode({{ version = 4, outputs = {{ coverage_gate = {{ value = {{ business_access_enabled = true, '
    'fingerprint = "applied", status = "pass", max_age = "6h", table_grant_count = {count} }} }}, '
    'table_grant_resource_keys = {{ value = {keys} }} }} }})'
)

_WS_TEST = '''
mock_provider "databricks" {{
  alias = "account"
}}
mock_provider "databricks" {{
  alias = "workspace"
}}
mock_provider "null" {{}}

override_data {{
  target = module.workspace.data.databricks_group.existing
  values = {{ id = 123 }}
}}

run "state" {{
  module {{
    source = "../data_access/tests/file_writer"
  }}
  variables {{
    files = {{
      "{env}/data_access/terraform.tfstate"   = {state}
      "{env}/data_access/.coverage_gate.json" = jsonencode({{ status = "pass", fingerprint = "applied", refreshed_at = "{refreshed}" }})
    }}
  }}
}}

run "can_run" {{
  command = plan
  variables {{
    governance_mode           = "legacy"
    env_dir                   = "{env}"
    databricks_account_id     = "account"
    databricks_client_id      = "service-principal"
    databricks_client_secret  = "secret"
    databricks_workspace_id   = "123"
    databricks_workspace_host = "https://example.invalid"
    sql_warehouse_id          = "warehouse"
    groups                    = {{ analysts = {{}} }}
    genie_spaces              = [{{ name = "Sales", genie_space_id = "space-1", uc_tables = ["cat.sch.customers"] }}]
    genie_space_configs       = {{ Sales = {{ acl_groups = {acl} }} }}
  }}
{expect}}}
'''


@needs_terraform
@pytest.mark.parametrize(
    "count, keys, acl, refused, refreshed",
    [
        # Matching pass, but the apply left zero table grants.
        (0, "[]", '["analysts"]', "the data_access layer has no business table grants in place", "@NOW@"),
        (0, "[]", "[]", None, "@NOW@"),
        # Grants exist, but not for this space's table and group.
        (2, '["cat.sch.customers|auditors", "cat.sch.orders|analysts"]', '["analysts"]',
         "lacks the SELECT grants its CAN_RUN groups need (cat.sch.customers|analysts)", "@NOW@"),
        (1, '["cat.sch.customers|analysts"]', '["analysts"]', None, "@NOW@"),
        # Everything in place, but the live refresh behind the pass is old
        # (raw workspace terraform, or apply-genie without its refresh).
        (1, '["cat.sch.customers|analysts"]', '["analysts"]',
         "older than coverage_gate_max_age (6h)", "2000-01-01T00:00:00Z"),
        (1, '["cat.sch.customers|analysts"]', "[]", None, "2000-01-01T00:00:00Z"),
        (1, '["cat.sch.customers|analysts"]', '["analysts"]',
         "records no live refresh", "2999-01-01T00:00:00Z"),
    ],
)
def test_workspace_root_withholds_can_run_without_the_spaces_grants(
        tmp_path, plugin_cache, count, keys, acl, refused, refreshed):
    root = shared_copy(tmp_path) / "roots" / "workspace"
    relative = "tests/.tmp/refusal"
    test_dir = root / relative
    test_dir.mkdir(parents=True)
    if refused:
        # The plan still succeeds: it withholds analysts (no ACL resource) and
        # the genie_can_run_withheld check names why.
        why = (f'contains(output.genie_space_missing_grants["sales"], "{refused.split("(")[-1].rstrip(")")}")'
               if "lacks the SELECT grants" in refused else f'strcontains(output.genie_exposure_blocker, "{refused}")')
        expect = (
            "  expect_failures = [check.genie_can_run_withheld]\n"
            "  assert {\n"
            f'    condition     = length(output.genie_space_can_run_withheld) == 1 && toset(output.genie_space_can_run_withheld["sales"]) == toset(["analysts"]) && !output.genie_space_acls_applied && {why}\n'
            '    error_message = "CAN_RUN must be withheld, for the expected reason"\n'
            "  }\n"
        )
    else:
        expect = ("  assert {\n"
                  "    condition     = length(output.genie_space_can_run_withheld) == 0\n"
                  '    error_message = "nothing may be withheld"\n'
                  "  }\n")
    (test_dir / "can_run.tftest.hcl").write_text(_WS_TEST.format(
        env=f"{relative}/env", state=_WS_STATE.format(count=count, keys=keys), acl=acl,
        refreshed=refreshed, expect=expect,
    ))
    env = tf_env(tmp_path, plugin_cache)
    tf_init(root, f"-test-directory={relative}", env=env)
    result = tf(root, "test", "-no-color", f"-test-directory={relative}", env=env)
    assert result.returncode == 0, result.stdout + result.stderr


def test_max_age_ceiling_is_the_same_everywhere():
    """The shared check is the authority; the variable validation only fails early."""
    check = (SHARED / "modules" / "coverage_gate_check" / "main.tf").read_text()
    variables = (SHARED / "modules" / "data_access" / "variables.tf").read_text()
    assert 'max_age_ceiling = "24h"' in check
    validation = variables[variables.index('variable "coverage_gate_max_age"'):]
    validation = validation[:validation.index("\n}\n")]
    assert 'timeadd("2000-01-01T00:00:00Z", "24h")' in validation
    assert "at most 24h" in validation
    # Both layers judge results with the shared module, not their own copy.
    for path in ("modules/data_access/main.tf", "roots/workspace/main.tf"):
        source = (SHARED / path).read_text()
        assert 'modules/coverage_gate_check"' in source or '"../coverage_gate_check"' in source, path
        assert "plantimestamp()" not in source, path


def test_apply_genie_refreshes_and_regates_before_the_workspace_apply():
    source = (SHARED / "Makefile.shared").read_text()
    body = source[source.index("\napply-genie:"):]
    body = body[:body.index("\n\n")]
    derive = body.index("_derive-before-exposure")
    gate = body.index("$(_COVERAGE_GATE) run")
    workspace = body.index("_apply-layer LAYER=workspace")
    assert derive < gate < workspace
    assert '--apply-flags="$(APPLY_FLAGS)"' in body
    assert "LAYER=data_access" not in body



# ── Revocation never waits on the gate (review #3, blocker 1) ────────────────

_APPLY_STUB = """#!/bin/sh
# Real terraform for console (so Terraform's own expressions decide); the
# workspace and data_access applies/plans/imports are recorded, not run.
case "$1 $3" in
  "workspace console"|"data_access console") exec {real} "$@" ;;
esac
echo "$1 $2 $3" >> {log}
exit 0
"""


# The import and Genie-adopt steps of _apply-layer call live Databricks APIs;
# stand them in with no-ops (the decision under test happens before them).
# The adopt preflight is stubbed below make (its script variable can't be overridden).
_OFFLINE_STEPS = ["IMPORT_EXISTING_SCRIPT=true"]
_OFFLINE_STUBS = {"genie_adopt_preflight.py": "true"}


def _with_stubs(environ, tmp_path, stubs):
    bin_dir = script_stubs.install(tmp_path / "stub-bin", stubs)
    return {**environ, "PATH": f"{bin_dir}:{environ['PATH']}"}

_GATE_OUTPUT_TYPE = ["object", {
    "business_access_enabled": "bool", "fingerprint": "string", "status": "string",
    "max_age": "string", "protection_fingerprint": "string", "deployment_binding": "string",
    "table_grant_count": "number",
}]


def _ws_state(groups):
    return json.dumps({"version": 4, "outputs": {}, "resources": [{
        "module": "module.workspace", "mode": "managed", "type": "null_resource",
        "name": "genie_space_acls", "provider": 'provider["registry.terraform.io/hashicorp/null"]',
        "instances": [{"index_key": "sales", "schema_version": 0,
                       "attributes": {"id": "1", "triggers": {"space_id": "space-1", "groups": groups}}}],
    }]})


@pytest.fixture
def genie_env(live_like_env, tmp_path, monkeypatch):
    """A prod env whose Sales agent has CAN_RUN for analysts, with UC unreachable."""
    env = live_like_env
    with (env / "env.auto.tfvars").open("a") as handle:
        handle.write(f'genie_spaces = [{{ name = "Sales", genie_space_id = "space-1", uc_tables = ["{TABLE}"] }}]\n')
    (env / "data_access" / "terraform.tfstate").write_text(json.dumps({"version": 4, "outputs": {
        "coverage_gate": {"value": {"business_access_enabled": True, "fingerprint": "applied", "status": "pass",
                                    "max_age": "6h", "protection_fingerprint": "applied",
                                    "deployment_binding": "applied", "table_grant_count": 2},
                          "type": _GATE_OUTPUT_TYPE},
        "table_grant_resource_keys": {"value": [f"{TABLE}|analysts", f"{TABLE}|auditors"],
                                      "type": ["list", "string"]},
    }, "resources": []}))
    (env / "terraform.tfstate").write_text(_ws_state("analysts"))
    fake = tmp_path / "fake_derive.py"
    fake.write_text(FAKE_DERIVE.format(shared=str(SHARED)))
    monkeypatch.setenv("LIVE_DDL", str(tmp_path / "live.sql"))
    monkeypatch.setenv("DERIVE_LOG", str(tmp_path / "derive.log"))
    monkeypatch.setenv("LIVE_UC_DOWN", "1")
    log = tmp_path / "applies.log"
    runner = tmp_path / "runner"
    runner.write_text(_APPLY_STUB.format(real=RUNNER, log=log))
    runner.chmod(0o755)

    def apply_genie(acl):
        (env / "abac.auto.tfvars").write_text(
            "groups = { analysts = {}, auditors = {} }\n"
            f"genie_space_configs = {{ Sales = {{ acl_groups = {acl} }} }}\n"
        )
        clean = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL", "APPLY_FLAGS")}
        result = subprocess.run(
            ["make", "--no-print-directory", "apply-genie", "ENV=prod", f"CLOUD_ROOT={env.parents[1]}",
             f"SHARED_ROOT={TF_SHARED}", f"ROOT_RUNNER={runner}", *_OFFLINE_STEPS],
            cwd=SHARED.parent / "aws", text=True, capture_output=True,
            env=_with_stubs(clean, tmp_path, {**_OFFLINE_STUBS, "derive_assignments.py": script_stubs.python_file(fake)}),
        )
        applied = log.exists() and "workspace prod apply" in log.read_text()
        return result, applied

    return env, apply_genie


@needs_terraform
@pytest.mark.parametrize("acl", ["[]", '["analysts"]'])
def test_apply_genie_keeps_or_revokes_can_run_when_uc_is_down(genie_env, acl):
    env, apply_genie = genie_env
    result, applied = apply_genie(acl)
    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert "live refresh of tags/DDL failed" in output
    assert "coverage check FAILED for data_access:prod" in output
    kept = ("kept except what this config removes (sales: -analysts)" if acl == "[]"
            else "kept and nothing is revoked")
    assert f"Existing Genie CAN_RUN access is {kept}; only new CAN_RUN groups wait" in output
    assert "clears on the next make release (or make apply) once the coverage check passes" in output
    assert applied, output
    assert json.loads(_gate_file(env).read_text())["status"] == "fail"


@needs_terraform
@pytest.mark.parametrize("acl, withheld", [
    ('["analysts", "auditors"]', "auditors"),
    # Mixed: analysts is revoked while auditors waits.
    ('["auditors"]', "auditors"),
])
def test_apply_genie_withholds_only_the_wider_can_run_when_uc_is_down(genie_env, acl, withheld):
    _env, apply_genie = genie_env
    result, applied = apply_genie(acl)
    output = result.stdout + result.stderr
    assert "Genie CAN_RUN withheld for workspace:prod" in output
    assert f"sales: +{withheld}" in output
    # The rest of the change is applied; then make fails, naming what waits.
    assert applied, output
    assert result.returncode != 0
    assert f"CAN_RUN sales: {withheld}" in output
    assert "Fix the coverage check, then re-run make apply ENV=prod" in output


def _tf_type(value):
    """The Terraform type JSON a state records for this (decoded) value."""
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return ["tuple", [_tf_type(item) for item in value]]
    return ["object", {key: _tf_type(item) for key, item in value.items()}]


def _data_access_state(env, keys, protection, binding):
    (env / "data_access" / "terraform.tfstate").write_text(json.dumps({
        "version": 4,
        "outputs": {"coverage_gate": {"value": {"business_access_enabled": True, "fingerprint": "applied",
                                                "status": "pass", "max_age": "6h",
                                                "protection_fingerprint": protection,
                                                "deployment_binding": binding,
                                                "table_grant_count": len(keys)}, "type": _GATE_OUTPUT_TYPE}},
        "resources": [{
            "module": "module.data_access", "mode": "managed", "type": "databricks_grant",
            "name": "table_access", "provider": 'provider["registry.terraform.io/databricks/databricks"].workspace',
            "instances": [{"index_key": key, "schema_version": 0, "attributes": {"id": key}} for key in keys],
        }],
    }))


def _failed_refresh_apply(env, tmp_path):
    """make _apply-layer data_access after the live refresh failed (UC down)."""
    cg.invalidate(env, "a live refresh of tags/DDL started and has not been checked since")
    log = tmp_path / "applies.log"
    runner = tmp_path / "runner"
    runner.write_text(_APPLY_STUB.format(real=RUNNER, log=log))
    runner.chmod(0o755)
    clean = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MAKELEVEL", "APPLY_FLAGS")}
    result = subprocess.run(
        ["make", "--no-print-directory", "_apply-layer", "LAYER=data_access", "TARGET_ENV=prod",
         f"LAYER_ENV_DIR={env / 'data_access'}", f"ROOT_RUNNER={runner}", *_OFFLINE_STEPS],
        cwd=SHARED.parent / "aws", text=True, capture_output=True, env=_with_stubs(clean, tmp_path, _OFFLINE_STUBS),
    )
    applied = log.exists() and "data_access prod apply" in log.read_text()
    return result, applied


@needs_terraform
@pytest.mark.parametrize("widen", [False, True])
def test_data_access_apply_keeps_grants_when_uc_is_down_but_never_adds_one(live_like_env, tmp_path, widen):
    env = live_like_env
    # What the last gated apply recorded: this grant, with today's protection.
    current = cg.query_inputs(RUNNER, "prod", env / "data_access", [])
    _data_access_state(env, [f"{TABLE}|analysts"], current["protection_fingerprint"],
                       current["deployment_binding"])
    if widen:
        abac = env / "data_access" / "abac.auto.tfvars"
        abac.write_text(abac.read_text().replace("groups = { analysts = {} }", "groups = { analysts = {}, auditors = {} }"))
    result, applied = _failed_refresh_apply(env, tmp_path)
    output = result.stdout + result.stderr
    # Either way the apply runs: keeping (and revoking) never waits.
    assert applied, output
    assert "removals and existing grants apply" in output
    if widen:
        # ... but the new grant is withheld, and make says so and fails.
        assert "1 new SELECT grant(s) are withheld" in output
        assert result.returncode != 0
        assert f"SELECT {TABLE}|auditors" in output
    else:
        assert result.returncode == 0, output
    # Terraform agrees: the same plan with the failed gate keeps analysts and
    # leaves auditors out.
    raw = _raw_plan(env)
    assert raw.returncode == 0, raw.stdout + raw.stderr
    assert f'table_access["{TABLE}|auditors"] will be created' not in raw.stdout
    if widen:
        assert "New business SELECT withheld" in " ".join((raw.stdout + raw.stderr).split())


@needs_terraform
@pytest.mark.parametrize("change", ["tag", "ddl"])
def test_revoke_applies_after_a_rederive_changed_the_protection(live_like_env, tmp_path, change):
    """Every kept grant's protection fingerprint moved; the revoke still applies."""
    env = live_like_env
    abac = env / "data_access" / "abac.auto.tfvars"
    abac.write_text(abac.read_text().replace("groups = { analysts = {} }", "groups = { analysts = {}, auditors = {} }"))
    before = cg.query_inputs(RUNNER, "prod", env / "data_access", [])
    _data_access_state(env, [f"{TABLE}|analysts", f"{TABLE}|auditors"], before["protection_fingerprint"],
                       before["deployment_binding"])
    state = json.loads((env / "data_access" / "terraform.tfstate").read_text())
    state["outputs"]["coverage_gate"]["value"]["protection"] = before["protection"]
    state["outputs"]["coverage_gate"]["type"][1]["protection"] = _tf_type(before["protection"])
    (env / "data_access" / "terraform.tfstate").write_text(json.dumps(state))
    # The re-derive: one more tag, or a re-read DDL. And auditors is revoked.
    text = abac.read_text().replace("groups = { analysts = {}, auditors = {} }", "groups = { analysts = {} }")
    if change == "tag":
        text = text.replace("tag_assignments = [\n", f'tag_assignments = [\n  {{ entity_type = "columns", entity_name = "{TABLE}.id", tag_key = "gr_treatment", tag_value = "email_partial" }},\n')
    else:
        (env / "ddl" / "_fetched.sql").write_text(DDL.replace("id BIGINT", "id BIGINT,\n  note STRING"))
    abac.write_text(text)
    after = cg.query_inputs(RUNNER, "prod", env / "data_access", [])
    assert after["protection_fingerprint"] != before["protection_fingerprint"]
    assert after["needs_gate"] is False and after["new_grants"] == []

    result, applied = _failed_refresh_apply(env, tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert applied
    raw = _raw_plan(env)
    assert raw.returncode == 0, raw.stdout + raw.stderr
    assert f'table_access["{TABLE}|auditors"] will be destroyed' in raw.stdout
    # Kept (the minimal state here plans it as a replacement, never a destroy).
    assert f'table_access["{TABLE}|analysts"] will be destroyed' not in raw.stdout
    assert "Resource precondition failed" not in raw.stdout + raw.stderr


_PROBLEMS = {"unrefreshed": "no live refresh", "expired": "refresh too old"}


def _refresh(age: timedelta, max_age: timedelta = timedelta(hours=6)) -> dict:
    """Console fields for a gate result refreshed `age` ago (a fresh one by default)."""
    at = datetime.now(timezone.utc) - age
    return {"refreshed_at": at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "fresh_until": (at + max_age).strftime("%Y-%m-%dT%H:%M:%SZ"), "problems": _PROBLEMS}


def _console_runner(tmp_path, answer):
    answer = {**_refresh(timedelta(minutes=1)), **answer}
    runner = tmp_path / "console-runner"
    runner.write_text(f"#!/bin/sh\necho '+ terraform console'\necho '\"{_encoded(answer)}\"'\n")
    runner.chmod(0o755)
    return runner


@pytest.mark.parametrize("answer, withheld, message", [
    # Exposure blocked: the group an ACL adds is withheld ...
    ({"groups": {"sales": "a,b"}, "blocker": "gate expired",
      "widening": {"sales": ["b"]}, "missing": {"sales": []}}, 1, "sales: +b"),
    # ... keeping, shrinking or clearing proceeds (with a warning).
    ({"groups": {"sales": "a"}, "blocker": "gate expired", "applied": {"sales": ["a"]},
      "widening": {"sales": []}, "missing": {"sales": []}}, 0,
     "(gate expired).\n  Existing Genie CAN_RUN access is kept and nothing is revoked; only new CAN_RUN "
     "groups wait. This clears on the next make release (or make apply) once the coverage check passes."),
    ({"groups": {"sales": ""}, "blocker": "gate expired", "applied": {"sales": ["a", "b"]},
      "widening": {"sales": []}, "missing": {"sales": []}}, 0,
     "Existing Genie CAN_RUN access is kept except what this config removes (sales: -a, b)"),
    # An older console answer without what is applied: no claim either way.
    ({"groups": {"sales": "a"}, "blocker": "gate expired",
      "widening": {"sales": []}, "missing": {"sales": []}}, 0,
     "Existing Genie CAN_RUN access is kept unless this config removes it"),
    # The layer is ready but this agent lacks its grants: the addition is withheld.
    ({"groups": {"sales": "a,b"}, "blocker": "",
      "widening": {"sales": ["b"]}, "missing": {"sales": ["t|b"]}}, 1, "lacks the SELECT grants"),
    # An agent missing from the widening map counts as widening.
    ({"groups": {"sales": "a"}, "blocker": "gate expired",
      "widening": {}, "missing": {}}, 1, "sales: +unknown"),
    # Ready: nothing to withhold.
    ({"groups": {"sales": "a,b"}, "blocker": "",
      "widening": {"sales": ["b"]}, "missing": {"sales": []}}, 0, ""),
    # There is no closed state to skip the check: a (legacy) enabled = false
    # in the answer is ignored and the widening is still withheld.
    ({"enabled": False, "groups": {"sales": "a,b"}, "blocker": "gate expired",
      "widening": {"sales": ["b"]}, "missing": {}}, 1, "sales: +b"),
])
def test_can_run_check_mirrors_what_the_workspace_withholds(tmp_path, capsys, answer, withheld, message):
    runner = _console_runner(tmp_path, answer)
    # Never refuses the apply: Terraform withholds the new groups and applies
    # the rest; make fails after the apply if anything was withheld.
    assert cg.can_run_check(tmp_path, "prod", runner, "") == 0
    err = capsys.readouterr().err
    assert message in err
    assert ("Genie CAN_RUN withheld" in err) == bool(withheld)
    assert json.loads((tmp_path / cg.CAN_RUN_FILENAME).read_text())["desired"] == answer["groups"]


# terraform console can't evaluate the gate's refresh-time checks
# (plantimestamp()), so the static blocker comes back "" and the check applies
# them itself: a pass resting on an old, future or malformed refresh still
# withholds widening, and still lets keeping, shrinking or clearing through.
@pytest.mark.parametrize("refresh, groups, widening, withheld, message", [
    # A timedelta is the refresh's age, turned into timestamps inside the test
    # so a long suite can't age a "fresh" case past the max age before it runs.
    (timedelta(hours=7), "a,b", ["b"], 1, "refresh too old"),
    (timedelta(hours=-1), "a,b", ["b"], 1, "no live refresh"),
    ({"refreshed_at": "", "fresh_until": ""}, "a,b", ["b"], 1, "no live refresh"),
    ({"refreshed_at": None, "fresh_until": None}, "a,b", ["b"], 1, "no live refresh"),
    (timedelta(hours=7), "a", [], 0, "refresh too old"),
    (timedelta(hours=5, minutes=50), "a,b", ["b"], 0, ""),
])
def test_can_run_check_applies_the_refresh_time_checks(tmp_path, capsys, refresh, groups, widening, withheld, message):
    fields = _refresh(refresh) if isinstance(refresh, timedelta) else refresh
    runner = _console_runner(tmp_path, {"groups": {"sales": groups}, "blocker": "",
                                        "widening": {"sales": widening}, "missing": {"sales": []},
                                        **fields})
    assert cg.can_run_check(tmp_path, "prod", runner, "") == 0
    err = capsys.readouterr().err
    assert message in err if message else "blocked" not in err
    assert ("Genie CAN_RUN withheld" in err) == bool(withheld)


def test_can_run_check_fails_closed_when_terraform_cant_answer(tmp_path):
    runner = tmp_path / "broken"
    runner.write_text("#!/bin/sh\necho 'Error acquiring the state lock' >&2\nexit 1\n")
    runner.chmod(0o755)
    assert cg.main(["can-run-check", "--env-dir", str(tmp_path), "--env-name", "prod",
                    "--runner", str(runner)]) == 2


@pytest.mark.parametrize("needs_gate, code", [(False, 0), (True, 1), (None, 1)])
def test_failed_gate_lets_through_only_what_terraform_says_needs_no_gate(
        env_dir, stub_runner, stub_validator, needs_gate, code):
    inputs = _inputs()
    if needs_gate is not None:
        inputs["needs_gate"] = needs_gate
    runner, _log = stub_runner(inputs)
    stub_validator(1)
    assert cg.run_gate(env_dir, "prod", runner, "", False) == code
    # Either way the recorded result is a failure: nothing new can open.
    assert json.loads(_gate_file(env_dir).read_text())["status"] == "fail"
