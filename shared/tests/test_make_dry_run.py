"""Regression tests for GNU Make dry-run safety in mixed recursive recipes."""

import base64
import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from tests import script_stubs


def _legacy(text: str) -> str:
    """Env config with no governance_mode was legacy before deterministic became the default."""
    return text if "governance_mode" in text else 'governance_mode = "legacy"\n' + text


ROOT = Path(__file__).parents[2]
CLOUD_ROOT = ROOT / "aws"


def _write_valid_env(env_dir):
    env_dir.mkdir(parents=True, exist_ok=True)
    text = (ROOT / "shared/env.auto.tfvars.example").read_text()
    text = (text.replace("<your-deployer-principal-id>", "d0000000-0000-0000-0000-00000000d001")
            .replace("<most-privileged-group>", "ops")
            .replace("<least-privileged-group>", "viewers"))
    text = text.replace(
        "genie_spaces = []",
        'genie_spaces = [{ name = "Fixture", genie_space_id = "fixture-id", acl_groups = ["ops"] }]',
    )
    (env_dir / "env.auto.tfvars").write_text(_legacy(text))


def test_offline_evidence_does_not_resolve_a_terraform_warehouse():
    makefile = (ROOT / "shared" / "Makefile.shared").read_text()
    recipe = makefile[makefile.index("\nevidence:"):makefile.index("audit-rulebook:")]
    offline, live = recipe.split("\telse \\\n")
    assert '"$(OFFLINE)"' in offline and "resolve_env_config.py" not in offline
    assert 'env -u GENIERAILS_EVIDENCE_INTEGRATION python3 "$(SHARED_ROOT)/evidence_report.py";' in offline
    assert "resolve_env_config.py" in live
    assert 'GENIERAILS_EVIDENCE_INTEGRATION=1 python3 "$(SHARED_ROOT)/evidence_report.py" --warehouse-id "$$warehouse_id"' in live


def _clean_env():
    return {
        key: value
        for key, value in os.environ.items()
        if key not in ("GNUMAKEFLAGS", "MAKEFLAGS", "MAKELEVEL")
    }


def _fixed_scenario_targets():
    makefile = (ROOT / "shared" / "Makefile.shared").read_text()
    pairs = []
    for target, recipe in re.findall(r"(?m)^(test[-\w]+):[^\n]*\n((?:\t.*\n)+)", makefile):
        match = re.search(r"--scenario ([A-Za-z0-9][\w-]*)", recipe)
        if match:
            pairs.append((target, match.group(1)))
    assert pairs
    return pairs


@pytest.mark.parametrize(("target", "scenario"), _fixed_scenario_targets())
def test_integration_scenario_targets_dry_run_their_own_recipe(tmp_path, target, scenario):
    result = subprocess.run(
        [
            "make",
            "-n",
            target,
            f"ENV_DIR={tmp_path / 'dev'}",
            f"ACCOUNT_ENV_DIR={tmp_path / 'account'}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert "Nothing to be done" not in output
    assert output.count("--scenario ") == 1
    assert f"--scenario {scenario}" in output
    assert f'--auth-file "{tmp_path / "dev" / "auth.auto.tfvars"}"' in output


@pytest.mark.parametrize(
    ("extra_args", "extra_env", "refused"),
    [
        (["DEST_ENV=prod"], {}, True),
        (["DEST_ENV="], {}, False),
        ([], {"DEST_ENV": "prod"}, False),
    ],
)
def test_integration_test_dest_env_guard_only_rejects_nonempty_command_line(
    tmp_path, extra_args, extra_env, refused
):
    args = [
        "make",
        "-n",
        "--no-print-directory",
        "integration-test",
        f"ENV_DIR={tmp_path / 'dev'}",
        f"ACCOUNT_ENV_DIR={tmp_path / 'account'}",
        *extra_args,
    ]
    env = _clean_env()
    env.update(extra_env)

    # A dry run still runs integration-test's $(MAKE) lines and their guards:
    # 8-11 s on a lightly loaded host, so allow a minute.
    result = subprocess.run(
        args,
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=env,
        timeout=60,
    )

    output = result.stdout + result.stderr
    message = "integration-test reads ITEST_DEST_ENV; DEST_ENV is the promote setting"
    assert (result.returncode != 0) is refused, output
    assert (message in output) is refused


@pytest.mark.parametrize("target", ["promote", "help"])
def test_dest_env_command_line_guard_is_scoped_to_integration_test(tmp_path, target):
    result = subprocess.run(
        [
            "make",
            "-n",
            "--no-print-directory",
            target,
            "DEST_ENV=prod",
            "DEST_CATALOG_MAP=dev=prod",
            f"ENV_DIR={tmp_path / 'dev'}",
            f"ACCOUNT_ENV_DIR={tmp_path / 'account'}",
            f"DEST_ENV_DIR={tmp_path / 'prod'}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert "integration-test reads ITEST_DEST_ENV" not in output


def test_apply_layer_dry_run_prints_but_does_not_execute_side_effects(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")

    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "-n",
            "_apply-layer",
            "LAYER=test",
            "TARGET_ENV=dev",
            f"LAYER_ENV_DIR={env_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    output = result.stdout + result.stderr
    assert "apply -parallelism=1 -auto-approve" in output
    assert "current_fingerprint" in output
    assert not runner_log.exists()
    assert not (env_dir / ".test.apply.sha").exists()


def test_apply_dry_run_does_not_reach_configured_account_layer(tmp_path):
    account_dir = tmp_path / "account"
    account_dir.mkdir()
    (account_dir / "abac.auto.tfvars").write_text("# present\n")

    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "-n",
            "apply",
            "ENV=account",
            f"ACCOUNT_ENV_DIR={account_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "_apply-layer LAYER=account" in result.stdout
    assert not runner_log.exists()
    assert not (account_dir / ".account.apply.sha").exists()


def test_apply_layer_real_path_keeps_command_and_fingerprint_behavior(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")

    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "--no-print-directory",
            "_apply-layer",
            "LAYER=test",
            "TARGET_ENV=dev",
            f"LAYER_ENV_DIR={env_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert runner_log.read_text().splitlines() == [
        "test dev apply -parallelism=1 -auto-approve"
    ]
    assert (env_dir / ".test.apply.sha").read_text().strip()


def test_force_apply_bypasses_a_matching_input_fingerprint(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")
    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text("#!/bin/sh\n" f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n")
    runner.chmod(0o755)
    command = [
        "make", "--no-print-directory", "_apply-layer", "LAYER=test", "TARGET_ENV=dev",
        f"LAYER_ENV_DIR={env_dir}", f"ROOT_RUNNER={runner}",
    ]
    first = subprocess.run(command, cwd=CLOUD_ROOT, text=True, capture_output=True, env=_clean_env())
    assert first.returncode == 0, first.stdout + first.stderr
    second = subprocess.run(command, cwd=CLOUD_ROOT, text=True, capture_output=True, env=_clean_env())
    assert "Skipping terraform apply" in second.stdout

    forced = subprocess.run(command + ["FORCE_APPLY=1"], cwd=CLOUD_ROOT, text=True,
                            capture_output=True, env=_clean_env())
    assert forced.returncode == 0, forced.stdout + forced.stderr
    assert "Skipping terraform apply" not in forced.stdout
    assert runner_log.read_text().splitlines() == [
        "test dev apply -parallelism=1 -auto-approve",
        "test dev apply -parallelism=1 -auto-approve",
    ]


def test_plan_real_target_skips_layers_with_missing_configs(tmp_path):
    env_dir = tmp_path / "env"
    _write_valid_env(env_dir)
    account_dir = tmp_path / "account"
    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "--no-print-directory",
            "plan",
            "ENV=dev",
            f"ENV_DIR={env_dir}",
            f"ACCOUNT_ENV_DIR={account_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert (
        f"=== Skipping terraform plan (data_access:dev): "
        f"no {env_dir}/data_access/abac.auto.tfvars ==="
    ) in result.stdout
    assert (
        f"=== Skipping terraform plan (workspace:dev): "
        f"no {env_dir}/abac.auto.tfvars ==="
    ) in result.stdout
    assert not runner_log.exists()


def test_plan_real_target_runs_configured_workspace_layers(tmp_path):
    env_dir = tmp_path / "env"
    _write_valid_env(env_dir)
    data_access_dir = env_dir / "data_access"
    data_access_dir.mkdir(parents=True)
    (env_dir / "abac.auto.tfvars").write_text("# present\n")
    (data_access_dir / "abac.auto.tfvars").write_text("# present\n")
    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    # The data_access plan first asks terraform console for the coverage-gate
    # inputs (asked again after the gate ran, so the inputs can't drift). The
    # config adds no grant (needs_gate false), so the failing gate (no live
    # refresh: the stubbed derive script fails) lets the plan proceed.
    inputs = base64.b64encode(json.dumps({
        "fingerprint": "f", "grant_tables": [], "acknowledged_columns": [], "needs_gate": False,
    }).encode()).decode()
    # The workspace plan first checks CAN_RUN; no ACL widens it here.
    closed_can_run = base64.b64encode(json.dumps({
        "groups": {}, "blocker": "", "widening": {}, "missing": {},
        "refreshed_at": "2000-01-01T00:00:00Z", "fresh_until": "2999-01-01T00:00:00Z", "problems": {},
    }).encode()).decode()
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s|%s\\n' \"$LAYER_ENV_DIR\" \"$*\" >> \"{runner_log}\"\n"
        f"if [ \"$1 $3\" = 'data_access console' ]; then echo '\"{inputs}\"'; fi\n"
        f"if [ \"$1 $3\" = 'workspace console' ]; then echo '\"{closed_can_run}\"'; fi\n"
        "if [ \"$1 $3\" = 'workspace show' ]; then echo '{\"resource_changes\":[],\"output_changes\":{}}'; fi\n"
    )
    runner.chmod(0o755)
    # Stands in for the live UC refresh (tests never reach Databricks); fails.
    derive = tmp_path / "derive.py"
    derive.write_text("raise SystemExit(1)\n")

    result = subprocess.run(
        [
            "make",
            "--no-print-directory",
            "plan",
            "ENV=dev",
            f"ENV_DIR={env_dir}",
            f"ACCOUNT_ENV_DIR={tmp_path / 'account'}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env={**_clean_env(), "PATH": f"{script_stubs.install(tmp_path / 'stub-bin', {'derive_assignments.py': script_stubs.python_file(derive)})}:{_clean_env()['PATH']}"},
    )

    assert result.returncode == 0, result.stdout + result.stderr
    calls = runner_log.read_text().splitlines()
    assert calls[:2] == [f"{data_access_dir}|data_access dev console"] * 2
    assert any(call.startswith(f"{data_access_dir}|data_access dev plan") for call in calls)
    assert f"{env_dir}|workspace dev console" in calls
    assert any(call.startswith(f"{env_dir}|workspace dev plan -out=") for call in calls)
    assert f"{env_dir}|workspace dev show -json" in "\n".join(calls)
    # No flag makes the gate "not required" any more: it always runs.
    assert "not required" not in result.stdout
    assert "=== Coverage Check (data_access:dev) ===" in result.stdout
    assert "Proceeding because this change weakens the protection" in result.stderr


@pytest.mark.parametrize("configured", [False, True])
def test_plan_real_target_handles_account_config(tmp_path, configured):
    account_dir = tmp_path / "account"
    if configured:
        account_dir.mkdir()
        (account_dir / "abac.auto.tfvars").write_text("# present\n")
    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s|%s\\n' \"$LAYER_ENV_DIR\" \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "--no-print-directory",
            "plan",
            "ENV=account",
            f"ENV_DIR={account_dir}",
            f"ACCOUNT_ENV_DIR={account_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    if configured:
        assert runner_log.read_text().splitlines() == [
            f"{account_dir}|account account plan"
        ]
    else:
        assert (
            f"=== Skipping terraform plan (account:account): "
            f"no {account_dir}/abac.auto.tfvars ==="
        ) in result.stdout
        assert not runner_log.exists()


def test_discovered_agent_attribution_changes_apply_fingerprint(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")
    discovered = env_dir / "discovered_uc_tables.auto.tfvars"
    discovered.write_text(
        'discovered_uc_tables = ["cat.sch.tbl"]\n'
        'discovered_table_agents = { "cat.sch.tbl" = ["Agent A", "Old A"] }\n'
    )
    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)
    args = [
        "make", "--no-print-directory", "_apply-layer", "LAYER=test",
        "TARGET_ENV=dev", f"LAYER_ENV_DIR={env_dir}", f"ROOT_RUNNER={runner}",
    ]

    first = subprocess.run(
        args, cwd=CLOUD_ROOT, text=True, capture_output=True, env=_clean_env()
    )
    first_fingerprint = (env_dir / ".test.apply.sha").read_text()
    discovered.write_text(
        'discovered_uc_tables = ["cat.sch.tbl"]\n'
        'discovered_table_agents = { "cat.sch.tbl" = ["Agent A"] }\n'
    )
    second = subprocess.run(
        args, cwd=CLOUD_ROOT, text=True, capture_output=True, env=_clean_env()
    )
    second_fingerprint = (env_dir / ".test.apply.sha").read_text()

    assert first.returncode == 0, first.stdout + first.stderr
    assert second.returncode == 0, second.stdout + second.stderr
    assert first_fingerprint != second_fingerprint
    assert runner_log.read_text().splitlines() == [
        "test dev apply -parallelism=1 -auto-approve",
        "test dev apply -parallelism=1 -auto-approve",
    ]


def test_apply_flags_reach_the_layer_and_change_fingerprint(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")
    (env_dir / "env.auto.tfvars").write_text(
        _legacy('coverage_gate_max_age = "6h"\n')
    )

    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    # The workspace apply first asks terraform console whether the change
    # opens CAN_RUN while exposure is blocked; nothing is blocked here.
    open_can_run = base64.b64encode(json.dumps({
        "groups": {}, "blocker": "", "widening": {}, "missing": {},
        "refreshed_at": "2000-01-01T00:00:00Z", "fresh_until": "2999-01-01T00:00:00Z", "problems": {},
    }).encode()).decode()
    runner.write_text(
        "#!/bin/sh\n"
        f"if [ \"$3\" = console ]; then echo '\"{open_can_run}\"'; exit 0; fi\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    base_args = [
        "make",
        "--no-print-directory",
        "_apply-layer",
        "LAYER=workspace",
        "TARGET_ENV=dev",
        f"LAYER_ENV_DIR={env_dir}",
        f"ROOT_RUNNER={runner}",
    ]
    rehearsed = subprocess.run(
        [*base_args, "APPLY_FLAGS=-var=coverage_gate_max_age=1h"],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )
    normal = subprocess.run(
        base_args,
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert rehearsed.returncode == 0, rehearsed.stdout + rehearsed.stderr
    assert normal.returncode == 0, normal.stdout + normal.stderr
    assert runner_log.read_text().splitlines() == [
        "workspace dev apply -parallelism=1 -auto-approve "
        "-var=coverage_gate_max_age=1h",
        "workspace dev apply -parallelism=1 -auto-approve",
    ]


# -O/--output-sync (and GNUMAKEFLAGS) need GNU Make 4+; Apple's make is 3.81.
# conftest.py runs these with gmake when `make` is older, else skips them.
@pytest.mark.gnu_make
def test_apply_layer_output_sync_is_not_mistaken_for_dry_run(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")

    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "-Oline",
            "_apply-layer",
            "LAYER=test",
            "TARGET_ENV=dev",
            f"LAYER_ENV_DIR={env_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert runner_log.read_text().splitlines() == [
        "test dev apply -parallelism=1 -auto-approve"
    ]
    assert (env_dir / ".test.apply.sha").read_text().strip()


def _run_recorded_apply(tmp_path, make_args, extra_env=None):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "abac.auto.tfvars").write_text("# present\n")
    runner_log = tmp_path / "runner.log"
    runner = tmp_path / "record-runner"
    runner.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" >> \"{runner_log}\"\n"
    )
    runner.chmod(0o755)
    env = _clean_env()
    env.update(extra_env or {})
    result = subprocess.run(
        [
            "make",
            *make_args,
            "_apply-layer",
            "LAYER=test",
            "TARGET_ENV=dev",
            f"LAYER_ENV_DIR={env_dir}",
            f"ROOT_RUNNER={runner}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=env,
    )
    return result, runner_log, env_dir / ".test.apply.sha"


@pytest.mark.parametrize(
    ("make_args", "extra_env"),
    [
        ([], {}),
        pytest.param(["-Oline"], {}, marks=pytest.mark.gnu_make),
        pytest.param(["-Onone"], {}, marks=pytest.mark.gnu_make),
        pytest.param(["--output-sync=line"], {}, marks=pytest.mark.gnu_make),
        pytest.param(["--no-print-directory", "-Oline"], {}, marks=pytest.mark.gnu_make),
        (["-I/tmp/nn"], {}),
        (["-j8", "-I/tmp/nn"], {}),
        pytest.param([], {"GNUMAKEFLAGS": "-Oline"}, marks=pytest.mark.gnu_make),
        (["ENV=dev"], {}),
        (["-j2"], {}),
        (["-B"], {}),
        (["FOO=nnn"], {}),
    ],
)
def test_real_make_options_execute_apply_layer(tmp_path, make_args, extra_env):
    result, runner_log, fingerprint = _run_recorded_apply(
        tmp_path, make_args, extra_env
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert runner_log.read_text().splitlines() == [
        "test dev apply -parallelism=1 -auto-approve"
    ]
    assert fingerprint.read_text().strip()


@pytest.mark.parametrize(
    "make_args",
    [
        ["-n"],
        ["--dry-run"],
        ["--recon"],
        ["--just-print"],
        ["-n", "-j2"],
        ["-s", "-n"],
    ],
)
def test_dry_run_options_do_not_execute_apply_layer(tmp_path, make_args):
    result, runner_log, fingerprint = _run_recorded_apply(tmp_path, make_args)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "apply -parallelism=1 -auto-approve" in result.stdout
    assert not runner_log.exists()
    assert not fingerprint.exists()


def test_keep_going_dry_run_is_refused_before_apply_layer_runs(tmp_path):
    # -k is refused at parse time for every guarded goal, dry run or not.
    result, runner_log, fingerprint = _run_recorded_apply(tmp_path, ["-kn"])
    assert result.returncode == 2, result.stdout + result.stderr
    assert "make _apply-layer refused: -i/-k are not supported" in result.stderr
    assert "apply -parallelism=1 -auto-approve" not in result.stdout
    assert not runner_log.exists()
    assert not fingerprint.exists()
