"""Make recipe output stays stable while inline Python moves to a script."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).parents[2]
BASE_REVISION = "2804b3c"
TARGETS = ("setup", "generate", "apply", "release", "promote-to", "destroy")
MAKE = os.environ.get("GENIERAILS_TEST_MAKE", "make")


def _baseline_makefile() -> str:
    result = subprocess.run(
        ["git", "show", f"{BASE_REVISION}:shared/Makefile.shared"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=True,
    )
    return result.stdout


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
    (cloud / "envs").symlink_to(ROOT / "aws/envs", target_is_directory=True)
    return cloud


def _dry_run(cloud: Path, target: str) -> str:
    env = {key: value for key, value in os.environ.items() if key not in {"MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS"}}
    result = subprocess.run(
        [MAKE, "-n", "--no-print-directory", target, "ENV=dev", "CONFIRM_DESTROY=dev"],
        cwd=cloud,
        text=True,
        capture_output=True,
        env=env,
        timeout=60,
    )
    return f"exit={result.returncode}\n{result.stdout}{result.stderr}"


def _without_helper_invocations(text: str, cloud: Path) -> str:
    # The only intentional output change is the command spelling: compare all
    # surrounding shell, ordering, messages and recursive make output exactly.
    text = re.sub(r'python3 "[^"]*/scripts/make_helpers\.py" [^;&|\n]+', "<MAKE_HELPER>", text)
    text = re.sub(r"python3 -c '(?:[^']|'\\'')*'(?: [^;&|\n]+)?", "<MAKE_HELPER>", text)
    text = re.sub(r"[ \t]*<MAKE_HELPER>[ \t]*", "<MAKE_HELPER>", text)
    return text.replace(str(cloud.parent), "<TREE>")


@pytest.mark.parametrize("target", TARGETS)
def test_key_target_dry_run_matches_main_except_helper_invocations(tmp_path, target):
    baseline = _tree(tmp_path / "baseline", _baseline_makefile())
    current = _tree(tmp_path / "current", (ROOT / "shared/Makefile.shared").read_text())
    assert _without_helper_invocations(_dry_run(current, target), current) == _without_helper_invocations(
        _dry_run(baseline, target), baseline
    )
