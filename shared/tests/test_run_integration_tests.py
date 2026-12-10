import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
import run_integration_tests as runner  # noqa: E402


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

    output = capsys.readouterr().out
    assert "WARN" in output
    assert "Could not discover warehouse ID" in output
