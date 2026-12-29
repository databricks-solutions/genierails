import json
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import run_integration_tests as runner  # noqa: E402
from scripts import run_parallel_tests as parallel_runner  # noqa: E402


_NO_STATE = object()
_DESTRUCTIVE_HELPERS = (
    "_preamble_cleanup", "_try_destroy", "_try_destroy_account",
    "_force_delete_groups", "_force_delete_tag_policies",
    "_force_delete_tag_assignments", "_force_delete_fgac_policies",
    "_drop_test_catalogs", "_teardown_data",
)


def _forbidden(name):
    def fail(*_args, **_kwargs):
        raise AssertionError(f"offline tripwire called: {name}")
    return fail


def _run_main(
    monkeypatch, tmp_path, capsys, *, args, state=_NO_STATE,
    envs_env=None, cloud="aws", allow_warehouse_resolution=False, state_file=None,
):
    """Run main with SDK/destructive tripwires; SCENARIOS stubs are (description, callable)."""
    import databricks.sdk

    state_file = state_file or tmp_path / f".test_env_state.{cloud}.json"
    if state is not _NO_STATE:
        state_file.write_text(json.dumps(state))
    monkeypatch.setattr(runner, "PROVISION_STATE_FILE", state_file)
    monkeypatch.setattr(runner, "CLOUD_ROOT", tmp_path / cloud)
    monkeypatch.setattr(runner, "MODULE_ROOT", tmp_path / "shared")
    warehouse_resolver = (
        (lambda *_args: "")
        if allow_warehouse_resolution
        else _forbidden("_resolve_warehouse_id")
    )
    monkeypatch.setattr(runner, "_resolve_warehouse_id", warehouse_resolver)
    monkeypatch.setattr(runner, "_TEST_SUFFIX", "")
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", _forbidden("WorkspaceClient"))
    monkeypatch.setattr(databricks.sdk, "AccountClient", _forbidden("AccountClient"))
    for name in _DESTRUCTIVE_HELPERS:
        monkeypatch.setattr(runner, name, _forbidden(name))
    monkeypatch.setattr(sys, "argv", ["run_integration_tests.py", *args])
    if envs_env is None:
        monkeypatch.delenv("ENVS_DIR", raising=False)
    else:
        monkeypatch.setenv("ENVS_DIR", str(envs_env))
    runner.main()
    return capsys.readouterr()


def test_missing_test_state_refuses_before_destructive_calls(tmp_path, monkeypatch, capsys):
    with pytest.raises(SystemExit) as exc:
        _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart"])

    assert exc.value.code != 0
    assert "Refusing to use the cloud wrapper's envs/ directory" in capsys.readouterr().err


@pytest.mark.parametrize("cloud", ["aws", "azure"])
def test_relative_ambient_makefile_envs_dir_is_not_an_explicit_override(
    tmp_path, monkeypatch, capsys, cloud,
):
    stock_envs = tmp_path / cloud / "envs"
    (stock_envs / "dev").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)

    with pytest.raises(SystemExit) as exc:
        _run_main(
            monkeypatch, tmp_path, capsys,
            args=["--scenario", "quickstart"], envs_env=f"{cloud}/envs", cloud=cloud,
        )

    assert exc.value.code != 0
    assert "Refusing to use the cloud wrapper's envs/ directory" in capsys.readouterr().err


@pytest.mark.parametrize("override", ["flag", "environment"])
def test_explicit_envs_dir_is_used(tmp_path, monkeypatch, capsys, override):
    envs = tmp_path / "explicit-envs"
    auth = envs / "dev" / "auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text("# test auth\n")
    seen = []
    monkeypatch.setitem(runner.SCENARIOS, "quickstart", ("test", lambda *_args, **_kwargs: seen.append(runner.ENVS_DIR)))
    args = ["--scenario", "quickstart", "--skip-fgac-quota-check"]
    envs_env = None
    if override == "flag":
        args += ["--envs-dir", str(envs)]
    else:
        envs_env = envs

    captured = _run_main(
        monkeypatch, tmp_path, capsys, args=args, envs_env=envs_env,
        allow_warehouse_resolution=True,
    )

    assert seen == [envs.resolve()]
    assert f"INTEGRATION ENV RESOLVED: envs_dir={envs.resolve()}" in captured.out
    assert f"source={'--envs-dir' if override == 'flag' else 'ENVS_DIR'}" in captured.out


def test_provisioned_test_state_is_used_and_reported(tmp_path, monkeypatch, capsys):
    envs = tmp_path / "provisioned-envs"
    auth = envs / "dev" / "auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text("# test auth\n")
    seen = []
    monkeypatch.setitem(runner.SCENARIOS, "quickstart", ("test", lambda *_args, **_kwargs: seen.append(runner.ENVS_DIR)))

    captured = _run_main(
        monkeypatch, tmp_path, capsys,
        args=["--scenario", "quickstart"],
        state={"test_envs_dir": str(envs), "run_id": "abcdef123"},
        allow_warehouse_resolution=True,
    )

    assert seen == [envs.resolve()]
    assert f"INTEGRATION ENV RESOLVED: envs_dir={envs.resolve()}" in captured.out
    assert f"state={(tmp_path / '.test_env_state.aws.json').resolve()} source=provisioned state" in captured.out


def test_matching_override_keeps_state_suffix_and_fresh_env(tmp_path, monkeypatch, capsys):
    envs = tmp_path / "provisioned-envs"
    auth = envs / "dev" / "auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text("# test auth\n")
    seen = []

    def scenario(_auth, _warehouse, _keep, *, fresh_env):
        seen.append((runner.ENVS_DIR, runner._TEST_SUFFIX, fresh_env))

    monkeypatch.setitem(runner.SCENARIOS, "quickstart", ("test description", scenario))
    captured = _run_main(
        monkeypatch, tmp_path, capsys,
        args=["--scenario", "quickstart", "--envs-dir", str(envs)],
        state={"test_envs_dir": str(envs), "run_id": "abcdef123"},
        allow_warehouse_resolution=True,
    )

    assert seen == [(envs.resolve(), "abcdef", True)]
    assert f"state={(tmp_path / '.test_env_state.aws.json').resolve()} source=--envs-dir" in captured.out


@pytest.mark.parametrize("state", [None, [], "not-an-object"])
def test_non_object_state_has_clean_invalid_state_exit(tmp_path, monkeypatch, capsys, state):
    with pytest.raises(SystemExit) as exc:
        _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart"], state=state)

    assert exc.value.code == 2
    assert "top-level JSON value must be an object" in capsys.readouterr().err


def test_malformed_state_refuses_before_warehouse_resolution(tmp_path, monkeypatch, capsys):
    (tmp_path / ".test_env_state.aws.json").write_text("{invalid")

    with pytest.raises(SystemExit) as exc:
        _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart"])

    assert exc.value.code == 2
    assert "invalid integration-test state" in capsys.readouterr().err


def test_state_path_that_is_not_a_file_is_reported_cleanly(tmp_path, monkeypatch, capsys):
    (tmp_path / ".test_env_state.aws.json").mkdir()

    with pytest.raises(SystemExit) as exc:
        _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart"])

    assert exc.value.code == 2
    assert "not a file" in capsys.readouterr().err


def test_list_is_offline_and_does_not_require_environment_resolution(tmp_path, monkeypatch, capsys):
    captured = _run_main(monkeypatch, tmp_path, capsys, args=["--list"])
    assert "Available scenarios" in captured.out


def test_make_integration_runners_clear_the_ambient_stock_envs_dir():
    makefile = (Path(__file__).parents[1] / "Makefile.shared").read_text()
    assert 'override _ITEST_RUNNER   := ENVS_DIR= CLOUD_ROOT="$(abspath $(CLOUD_ROOT))"' in makefile
    assert (
        '\tENVS_DIR= CLOUD_ROOT="$(abspath $(CLOUD_ROOT))" CLOUD_PROVIDER=$(CLOUD) '
        'python3 "$(SHARED_ROOT)/scripts/run_parallel_tests.py"'
    ) in makefile


@pytest.mark.parametrize("parent_envs", ["aws/envs", ""])
def test_parallel_scenario_child_resolves_from_state_not_parent_envs(
    tmp_path, monkeypatch, parent_envs,
):
    captured = {}

    def fake_run(args, **kwargs):
        captured["args"] = args
        captured["kwargs"] = kwargs
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setenv("ENVS_DIR", parent_envs)
    monkeypatch.setattr(parallel_runner, "CLOUD_ROOT", tmp_path / "aws")
    monkeypatch.setattr(parallel_runner.subprocess, "run", fake_run)
    state_file = str(tmp_path / "scenario-state.json")

    result = parallel_runner.run_scenario(
        "quickstart", "auth.auto.tfvars", state_file, "abcdef123", "aws", "suite-1",
    )

    child_env = captured["kwargs"]["env"]
    assert result["status"] == "passed"
    assert child_env["_PARALLEL_STATE_FILE"] == state_file
    assert child_env["CLOUD_ROOT"] == str((tmp_path / "aws"))
    assert not child_env.get("ENVS_DIR")
    assert captured["args"][2:4] == ["--scenario", "quickstart"]


def test_invalid_state_with_explicit_override_warns(tmp_path, monkeypatch, capsys):
    envs = tmp_path / "explicit-envs"
    auth = envs / "dev" / "auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text("# test auth\n")
    monkeypatch.setitem(runner.SCENARIOS, "quickstart", ("test", lambda *_args, **_kwargs: None))

    captured = _run_main(
        monkeypatch, tmp_path, capsys,
        args=["--scenario", "quickstart", "--envs-dir", str(envs)],
        state=[], allow_warehouse_resolution=True,
    )

    state_file = tmp_path / ".test_env_state.aws.json"
    assert captured.err == (
        f"WARNING: ignoring invalid integration-test state {state_file}: "
        "top-level JSON value must be an object\n"
    )


def test_multi_env_warehouse_fallback_warns_without_name_error(tmp_path, monkeypatch, capsys):
    envs = tmp_path / "envs"
    for name, state in (("dev", "dev-state"), ("bu2", "bu2-state")):
        env_dir = envs / name
        env_dir.mkdir(parents=True)
        (env_dir / "terraform.tfstate").write_text(state)

    monkeypatch.setattr(runner, "ENVS_DIR", envs)
    monkeypatch.setattr(runner.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(runner, "_patch_warehouse_id_in_env_tfvars", lambda *_args: "")
    monkeypatch.setattr(runner, "_resolve_warehouse_id", lambda *_args: "")

    no_op_names = (
        "_banner", "_preamble_cleanup", "_step", "_make", "_copy_auth",
        "_write_env_tfvars", "_assert_contains", "_assert_not_contains",
        "_assert_genie_space_id_file", "_verify_data", "_force_account_reapply",
        "_assert_file_exists",
    )
    for name in no_op_names:
        monkeypatch.setattr(runner, name, lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runner, "_setup_data", lambda *_args, **_kwargs: "")

    runner.scenario_multi_env(Path("auth.auto.tfvars"), "", keep_data=True)

    output = capsys.readouterr().err
    assert "Could not discover warehouse ID" in output


def test_copy_auth_writes_owner_only_from_loose_source(tmp_path, monkeypatch):
    envs = tmp_path / "envs"
    source = envs / "dev" / "auth.auto.tfvars"
    destination = envs / "bu2" / "auth.auto.tfvars"
    source.parent.mkdir(parents=True)
    destination.parent.mkdir(parents=True)
    source.write_text('databricks_client_secret = "secret"\n')
    source.chmod(0o644)
    monkeypatch.setattr(runner, "ENVS_DIR", envs)

    runner._copy_auth("dev", "bu2")

    assert destination.read_text() == source.read_text()
    assert stat.S_IMODE(destination.stat().st_mode) == 0o600


# ── Where the provisioned state lives (never under shared/) ──────────────────

SHARED = Path(__file__).resolve().parents[1]
REPO = SHARED.parent


def _default_paths(**env):
    """Each runner's default state path, from a fresh interpreter (no _PARALLEL_STATE_FILE unless given)."""
    import os

    child_env = {k: v for k, v in os.environ.items() if k not in ("_PARALLEL_STATE_FILE", "_PARALLEL_SUITE_ID")}
    child_env.update(env)
    code = ("from scripts import run_integration_tests as r, provision_test_env as p\n"
            "print(r.PROVISION_STATE_FILE); print(p.STATE_FILE)")
    out = subprocess.run([sys.executable, "-c", code], cwd=SHARED, env=child_env,
                         capture_output=True, text=True, check=True).stdout.split()
    return [Path(line) for line in out[-2:]]


def test_default_provision_state_file_is_not_under_shared():
    runner_default, provision_default = _default_paths(CLOUD_PROVIDER="aws")
    # release_gate.py's clean check refuses any ignored non-cache file under shared/,
    # so a state file there made make rehearse and make release-plan refuse.
    for path in (runner_default, provision_default):
        assert not path.resolve().is_relative_to(SHARED.resolve()), path
    assert runner_default == provision_default == REPO / ".genierails-state" / "test_env_state.aws.json"
    if (REPO / ".git").exists():
        ignored = subprocess.run(["git", "-C", str(REPO), "check-ignore", "-q", "--no-index",
                                  str(runner_default.relative_to(REPO))])
        assert ignored.returncode == 0, "the root .gitignore must ignore the provisioned state"


def test_parallel_state_file_override_still_wins(tmp_path):
    override = tmp_path / ".test_env_state.aws.suite.quickstart.json"
    assert _default_paths(_PARALLEL_STATE_FILE=str(override)) == [override, override]


def _legacy_layout(monkeypatch, tmp_path):
    from scripts import integration_state

    state_dir, legacy_dir = tmp_path / "repo" / ".genierails-state", tmp_path / "repo" / "shared" / "scripts"
    legacy_dir.mkdir(parents=True)
    monkeypatch.setattr(integration_state, "STATE_DIR", state_dir)
    monkeypatch.setattr(integration_state, "LEGACY_DIR", legacy_dir)
    return integration_state.state_file("aws"), legacy_dir / ".test_env_state.aws.json"


def test_an_old_location_state_file_is_moved_and_used(tmp_path, monkeypatch, capsys):
    new, legacy = _legacy_layout(monkeypatch, tmp_path)
    envs = tmp_path / "test-envs"
    (envs / "dev").mkdir(parents=True)
    (envs / "dev" / "auth.auto.tfvars").write_text("# test auth\n")
    legacy.write_text(json.dumps({"test_envs_dir": str(envs), "run_id": "abcdef123"}))
    legacy.chmod(0o600)
    seen = []
    monkeypatch.setitem(runner.SCENARIOS, "quickstart", ("test", lambda *a, **k: seen.append(runner.ENVS_DIR)))

    captured = _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart"],
                         state_file=new, allow_warehouse_resolution=True)

    assert not legacy.exists() and stat.S_IMODE(new.stat().st_mode) == 0o600
    assert json.loads(new.read_text())["run_id"] == "abcdef123"
    assert seen == [envs.resolve()]
    assert f"state={new.resolve()} source=provisioned state" in captured.out
    assert f"moved integration-test state {legacy} -> {new}" in captured.err


def test_old_and_new_state_files_refuse_before_anything_runs(tmp_path, monkeypatch, capsys):
    new, legacy = _legacy_layout(monkeypatch, tmp_path)
    legacy.write_text('{"run_id": "old000"}')
    new.parent.mkdir()
    new.write_text('{"run_id": "new000"}')

    with pytest.raises(SystemExit) as exc:
        _run_main(monkeypatch, tmp_path, capsys, args=["--scenario", "quickstart"], state_file=new)

    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "two integration-test state files exist" in err and str(legacy) in err and str(new) in err
    assert legacy.read_text() == '{"run_id": "old000"}' and new.read_text() == '{"run_id": "new000"}'


def test_an_explicit_state_path_never_migrates(tmp_path, monkeypatch):
    from scripts import integration_state

    _new, legacy = _legacy_layout(monkeypatch, tmp_path)
    legacy.write_text("{}")
    other = tmp_path / "elsewhere.json"
    assert integration_state.migrate_legacy(other) == other
    assert legacy.exists() and not other.exists()


def test_a_legacy_path_that_is_not_a_file_refuses(tmp_path, monkeypatch):
    from scripts import integration_state

    new, legacy = _legacy_layout(monkeypatch, tmp_path)
    legacy.mkdir()
    with pytest.raises(integration_state.StateMigrationError, match="not a regular file"):
        integration_state.migrate_legacy(new)
