import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import integration_state
from scripts import run_parallel_tests as runner


def _state_dirs(monkeypatch, state_dir, legacy_dir=None):
    """Per-scenario state in state_dir (the repo-root .genierails-state/ normally)."""
    monkeypatch.setattr(integration_state, "STATE_DIR", state_dir)
    monkeypatch.setattr(integration_state, "LEGACY_DIR", legacy_dir or state_dir / "legacy-scripts")


def test_per_scenario_state_files_live_outside_shared():
    state_file = integration_state.state_file("aws", "suite", "quickstart")
    assert state_file.parent == integration_state.REPO_ROOT / ".genierails-state"
    assert not state_file.is_relative_to(Path(runner.SCRIPT_DIR).parent)  # never under shared/
    # provision_test_env.py derives the scenario's test envs dir from the last name part.
    assert state_file.stem.split(".")[-1] == "quickstart"


def test_an_old_per_scenario_state_file_is_moved_and_torn_down(monkeypatch, tmp_path):
    legacy_dir = tmp_path / "shared-scripts"
    legacy_dir.mkdir()
    legacy = legacy_dir / ".test_env_state.aws.suite.quickstart.json"
    legacy.write_text('{"run_id": "old"}')
    _state_dirs(monkeypatch, tmp_path / "state", legacy_dir)
    seen = []
    monkeypatch.setattr(runner, "teardown_scenario",
                        lambda scenario, state, *a, **k: seen.append(Path(state).read_text()) or False)

    result = runner.provision_for_scenario("quickstart", tmp_path / "account.env", "aws", "suite")

    assert seen == ['{"run_id": "old"}']  # the live environment it records is torn down first
    assert result["teardown_failed"] is True
    assert not legacy.exists()
    assert (tmp_path / "state" / "test_env_state.aws.suite.quickstart.json").read_text() == '{"run_id": "old"}'


def test_old_and_new_per_scenario_state_files_refuse(monkeypatch, tmp_path):
    legacy_dir = tmp_path / "shared-scripts"
    legacy_dir.mkdir()
    (legacy_dir / ".test_env_state.aws.suite.quickstart.json").write_text('{"run_id": "old"}')
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "test_env_state.aws.suite.quickstart.json").write_text('{"run_id": "new"}')
    _state_dirs(monkeypatch, tmp_path / "state", legacy_dir)
    monkeypatch.setattr(runner, "teardown_scenario", lambda *a, **k: pytest.fail("must refuse first"))

    result = runner.provision_for_scenario("quickstart", tmp_path / "account.env", "aws", "suite")

    assert result["status"] == "provision_failed"
    assert "two integration-test state files exist" in result["error"]


def test_teardown_scenario_reports_failure(monkeypatch, tmp_path):
    state_file = tmp_path / "state.json"
    state_file.write_text("{}")
    env_file = tmp_path / "account.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=a\n")

    monkeypatch.setattr(runner, "_cleanup_account_resources", lambda *args: None)
    monkeypatch.setattr(
        runner.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 9, "", "denied"),
    )

    assert runner.teardown_scenario("quickstart", str(state_file), env_file, "aws") is False


def test_provision_failure_with_state_file_runs_teardown(monkeypatch, tmp_path):
    state_file = tmp_path / "test_env_state.aws.suite.quickstart.json"
    env_file = tmp_path / "account.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=a\n")
    calls = []

    def fake_run(*args, **kwargs):
        state_file.write_text('{"run_id": "abc123", "test_envs_dir": ""}')
        return subprocess.CompletedProcess(args[0], 4, "provision failed", "")

    _state_dirs(monkeypatch, tmp_path)
    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    monkeypatch.setattr(
        runner,
        "teardown_scenario",
        lambda scenario, state, env, cloud, suffix="": calls.append((scenario, state, env, cloud)) or False,
    )

    result = runner.provision_for_scenario("quickstart", env_file, "aws", "suite")

    assert result["status"] == "provision_failed"
    assert result["teardown_failed"] is True
    assert calls == [("quickstart", str(state_file), env_file, "aws")]


def test_existing_state_file_teardown_failure_refuses_to_overwrite(monkeypatch, tmp_path):
    state_file = tmp_path / "test_env_state.aws.suite.quickstart.json"
    state_file.write_text('{"run_id": "old"}')
    env_file = tmp_path / "account.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=a\n")

    _state_dirs(monkeypatch, tmp_path)
    monkeypatch.setattr(runner, "teardown_scenario", lambda *args, **kwargs: False)

    result = runner.provision_for_scenario("quickstart", env_file, "aws", "suite")

    assert result["status"] == "provision_failed"
    assert result["teardown_failed"] is True
    assert state_file.exists()
    assert state_file.read_text() == '{"run_id": "old"}'


def test_state_file_is_unlinked_only_after_successful_run_teardown(monkeypatch, tmp_path):
    env_file = tmp_path / "account.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=a\n")
    state_file = tmp_path / "state.json"
    state_file.write_text("{}")

    monkeypatch.setattr(
        runner.argparse.ArgumentParser,
        "parse_args",
        lambda self: SimpleNamespace(
            env_file=str(env_file),
            scenarios="quickstart",
            max_parallel=1,
            keep_envs=False,
            no_fail_fast=False,
        ),
    )
    monkeypatch.setattr(runner.time, "strftime", lambda *_args, **_kwargs: "suite")
    monkeypatch.setattr(runner, "_cleanup_account_resources", lambda *args: None)
    monkeypatch.setattr(runner, "_report_leftover_groups", lambda *args: [])
    monkeypatch.setattr(
        runner,
        "provision_for_scenario",
        lambda *args, **kwargs: {
            "scenario": "quickstart",
            "status": "provisioned",
            "state_file": str(state_file),
            "auth_file": str(tmp_path / "auth.auto.tfvars"),
            "run_id": "abc123",
        },
    )
    Path(tmp_path / "auth.auto.tfvars").write_text("")
    monkeypatch.setattr(
        runner,
        "run_scenario",
        lambda *args, **kwargs: {"scenario": "quickstart", "status": "passed", "elapsed": 1},
    )
    monkeypatch.setattr(runner, "teardown_scenario", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        runner.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 0, "1 passed\n", ""),
    )

    try:
        runner.main()
    except SystemExit as exc:
        assert exc.code == 1
    else:
        raise AssertionError("main() should exit")

    assert state_file.exists()


def test_retry_after_prior_teardown_failure_tears_down_fresh_env_and_fails(monkeypatch, tmp_path, capsys):
    env_file = tmp_path / "account.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=a\n")
    auth_file = tmp_path / "auth.auto.tfvars"
    auth_file.write_text("")
    state_file = tmp_path / "state.json"
    state_file.write_text("{}")
    calls = []
    teardowns = []

    monkeypatch.setattr(
        runner.argparse.ArgumentParser,
        "parse_args",
        lambda self: SimpleNamespace(
            env_file=str(env_file),
            scenarios="quickstart",
            max_parallel=1,
            keep_envs=False,
            no_fail_fast=False,
        ),
    )
    monkeypatch.setattr(runner.time, "strftime", lambda *_args, **_kwargs: "suite")
    monkeypatch.setattr(runner, "_cleanup_account_resources", lambda *args: None)
    monkeypatch.setattr(runner, "_report_leftover_groups", lambda *args: [])

    def fake_provision(*_args, **_kwargs):
        calls.append(1)
        if len(calls) == 1:
            return {
                "scenario": "quickstart",
                "status": "provision_failed",
                "error": "partial",
                "teardown_failed": True,
            }
        return {
            "scenario": "quickstart",
            "status": "provisioned",
            "state_file": str(state_file),
            "auth_file": str(auth_file),
            "run_id": "abc123",
        }

    monkeypatch.setattr(runner, "provision_for_scenario", fake_provision)
    monkeypatch.setattr(
        runner,
        "run_scenario",
        lambda *args, **kwargs: {"scenario": "quickstart", "status": "passed", "elapsed": 1},
    )
    monkeypatch.setattr(
        runner,
        "teardown_scenario",
        lambda _scenario, state, *_args, **_kwargs: teardowns.append(state) or True,
    )
    monkeypatch.setattr(
        runner.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 0, "1 passed\n", ""),
    )

    try:
        runner.main()
    except SystemExit as exc:
        assert exc.code == 1
    else:
        raise AssertionError("main() should exit")

    assert len(calls) == 2
    # The retry's fresh environment must be torn down (no leak) ...
    assert teardowns == [str(state_file)]
    assert not state_file.exists()
    # ... while the run is still reported as failed.
    out = capsys.readouterr().out
    assert "TEARDOWN FAILED (previous attempt)" in out
    assert "1 scenario(s) FAILED" in out


def test_parallel_summary_fails_when_only_teardown_fails(monkeypatch, tmp_path, capsys):
    env_file = tmp_path / "account.env"
    env_file.write_text("DATABRICKS_ACCOUNT_ID=a\n")
    auth_file = tmp_path / "auth.auto.tfvars"
    auth_file.write_text("")
    state_file = tmp_path / "state.json"
    state_file.write_text("{}")

    monkeypatch.setattr(
        runner.argparse.ArgumentParser,
        "parse_args",
        lambda self: SimpleNamespace(
            env_file=str(env_file),
            scenarios="quickstart",
            max_parallel=1,
            keep_envs=False,
            no_fail_fast=False,
        ),
    )
    monkeypatch.setattr(runner.time, "strftime", lambda *_args, **_kwargs: "suite")
    monkeypatch.setattr(runner, "_cleanup_account_resources", lambda *args: None)
    monkeypatch.setattr(runner, "_report_leftover_groups", lambda *args: [])
    monkeypatch.setattr(
        runner,
        "provision_for_scenario",
        lambda *args, **kwargs: {
            "scenario": "quickstart",
            "status": "provisioned",
            "state": {"workspace_name": "ws"},
            "state_file": str(state_file),
            "auth_file": str(auth_file),
            "run_id": "abc123",
        },
    )
    monkeypatch.setattr(
        runner,
        "run_scenario",
        lambda *args, **kwargs: {"scenario": "quickstart", "status": "passed", "elapsed": 1},
    )
    monkeypatch.setattr(runner, "teardown_scenario", lambda *args, **kwargs: False)

    def fake_run(*args, **kwargs):
        return subprocess.CompletedProcess(args[0], 0, "1 passed\n", "")

    monkeypatch.setattr(runner.subprocess, "run", fake_run)

    try:
        runner.main()
    except SystemExit as exc:
        assert exc.code == 1
    else:
        raise AssertionError("main() should exit")

    assert "TEARDOWN FAILED" in capsys.readouterr().out
