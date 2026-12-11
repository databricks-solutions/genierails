"""Regression tests for the Makefile rehearsal pipeline."""

import os
import shlex
import subprocess
from pathlib import Path


ROOT = Path(__file__).parents[2]
CLOUD_ROOT = ROOT / "aws"


def _clean_env():
    return {
        key: value
        for key, value in os.environ.items()
        if key not in ("VERIFY_KEY_COLUMN", "MAKEFLAGS", "MAKELEVEL")
    }


def _legacy_env_dir(tmp_path):
    """The legacy rehearse sequence: an env with no governance_mode is deterministic."""
    env_dir = tmp_path / "envs" / "dev"
    env_dir.mkdir(parents=True)
    (env_dir / "env.auto.tfvars").write_text('governance_mode = "legacy"\n')
    return env_dir


def _recording_stub(tmp_path):
    log = tmp_path / "recursive-make.log"
    stub = tmp_path / "record-successful-make"
    stub.write_text(
        "#!/bin/sh\n"
        # The one-time token the caller hands a nested apply so it skips its own derive.
        'args="$*"; if [ -n "$GENIERAILS_EXPOSURE_TOKEN" ] && [ -f "$GENIERAILS_EXPOSURE_TOKEN" ]; then '
        'args="$args <exposure-token>"; rm -f "$GENIERAILS_EXPOSURE_TOKEN"; fi\n'
        f"printf '%s\\n' \"$args\" >> \"{log}\"\n"
        "exit 0\n"
    )
    stub.chmod(0o755)
    return stub, log


def _recorded_calls(log):
    return [shlex.split(line) for line in log.read_text().splitlines()]


def test_rehearse_stops_after_first_failing_stage(tmp_path):
    log = tmp_path / "recursive-make.log"
    stub = tmp_path / "record-failing-make"
    stub.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$1\" >> \"{log}\"\n"
        "exit 1\n"
    )
    stub.chmod(0o755)

    result = subprocess.run(
        [
            "make",
            "rehearse",
            "ENV=dev", f"ENV_DIR={_legacy_env_dir(tmp_path)}",
            "VERIFY_KEY_COLUMN=customer_id",
            f"MAKE={stub}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode != 0
    assert log.read_text().splitlines() == ["_derive-before-exposure"]


def test_rehearse_rejects_prod_before_any_recursive_make_call(tmp_path):
    stub, log = _recording_stub(tmp_path)
    result = subprocess.run(
        ["make", "rehearse", "ENV=prod", f"MAKE={stub}"],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode != 0
    assert not log.exists()
    output = result.stdout + result.stderr
    assert "rehearse: ENV=prod is not allowed" in output
    assert "make release ENV=prod" in output
    assert "business_access_enabled" not in output


def test_rehearse_with_key_derives_validates_gates_applies_and_verifies(tmp_path):
    stub, log = _recording_stub(tmp_path)
    result = subprocess.run(
        [
            "make",
            "rehearse",
            "ENV=dev", f"ENV_DIR={_legacy_env_dir(tmp_path)}",
            "VERIFY_KEY_COLUMN=  customer_id  ",
            f"MAKE={stub}",
        ],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    output = result.stdout + result.stderr
    assert _recorded_calls(log) == [
        ["_derive-before-exposure", "ENV=dev", "APPLY_FLAGS="],
        ["validate-generated", "ENV=dev"],
        ["coverage-gate", "ENV=dev"],
        ["apply", "ENV=dev", "APPLY_FLAGS=", "_STAGED_CONFIRM=0", "<exposure-token>"],
        ["_verify-access-gate", "ENV=dev", "VERIFY_FROM_TFVARS=", "VERIFY_ENV_FILE=", "VERIFY_PRE_GRANT=",
         "VERIFY_KEY_COLUMN=customer_id"],
    ]
    # No gate toggle: nothing passes or writes the retired flag.
    assert "business_access_enabled" not in log.read_text() + output
    assert not any(
        mutation in output
        for mutation in ("sed ", "perl ", "env.auto.tfvars >>", "env.auto.tfvars >")
    )


def test_rehearse_without_key_runs_key_independent_live_verification(tmp_path):
    stub, log = _recording_stub(tmp_path)
    result = subprocess.run(
        ["make", "rehearse", "ENV=dev", f"ENV_DIR={_legacy_env_dir(tmp_path)}", f"MAKE={stub}"],
        cwd=CLOUD_ROOT,
        text=True,
        capture_output=True,
        env=_clean_env(),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    output = result.stdout + result.stderr
    assert _recorded_calls(log) == [
        ["_derive-before-exposure", "ENV=dev", "APPLY_FLAGS="],
        ["validate-generated", "ENV=dev"],
        ["coverage-gate", "ENV=dev"],
        ["apply", "ENV=dev", "APPLY_FLAGS=", "_STAGED_CONFIRM=0", "<exposure-token>"],
        ["_verify-access-gate", "ENV=dev", "VERIFY_FROM_TFVARS=", "VERIFY_ENV_FILE=", "VERIFY_PRE_GRANT="],
    ]
    assert "skipped verify-access" not in output
