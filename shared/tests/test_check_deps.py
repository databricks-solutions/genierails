"""Make checks shared/requirements.txt is installed before anything mutates; the manifest is the one source.

A missing package used to surface only in the data_access layer's masking
deploy, after the account layer had applied. scripts/check_deps.py now runs
at make parse time for every guarded (mutating) goal, and as a prerequisite of
_guard-not-databricks-compute, which every state-changing target requires
(tests/test_databricks_compute_guard.py enforces that).
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import hcl2
import pytest

from scripts import check_deps
from scripts import hcl2_guard

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "shared"
REFUSAL = "refused before any recipe ran (missing Python packages, above)"
INSTALL = f"install the pinned set with: python3 -m pip install -r {SHARED / 'requirements.txt'}"


# -- the dependency list ---------------------------------------------------------

def test_the_preflight_checks_exactly_the_runtime_manifest():
    assert check_deps.pinned() == {"python-hcl2": "7.3.1", "databricks-sdk": "0.150.0", "pyyaml": "6.0.3"}
    assert check_deps.missing() == []


def test_python_hcl2_manifest_pin_stays_below_8_and_runtime_rejects_8(monkeypatch):
    assert check_deps.pinned()["python-hcl2"].split(".", 1)[0] == "7"
    assert hcl2_guard.PIN.endswith(",<8")

    monkeypatch.setattr(hcl2_guard, "installed_version", lambda: "8.0.0")
    with pytest.raises(hcl2_guard.Hcl2VersionError, match="unsupported"):
        hcl2_guard.assert_supported_hcl2()


def test_the_preflight_names_a_package_that_is_not_installed(tmp_path):
    requirements = tmp_path / "requirements.txt"
    requirements.write_text("# comment\npyyaml==6.0.3\ngenierails-not-a-real-package==1.0\n")
    assert check_deps.missing(requirements) == ["genierails-not-a-real-package"]


# -- make refuses before any recipe, and before the account layer -----------------

@pytest.fixture
def site(tmp_path):
    """aws/Makefile over this shared/, with a python3 that sees no site-packages and a logging terraform."""
    repo = tmp_path / "repo"
    (repo / "aws").mkdir(parents=True)
    (repo / "aws" / "Makefile").write_text((ROOT / "aws" / "Makefile").read_text())
    (repo / "shared").symlink_to(SHARED)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "python3").write_text(f'#!/bin/sh\nexec "{sys.executable}" -S "$@"\n')
    (bin_dir / "terraform").write_text('#!/bin/sh\necho "terraform $*" >> "$CALL_LOG"\n')
    for tool in ("python3", "terraform"):
        (bin_dir / tool).chmod(0o755)
    return {"repo": repo, "bin": bin_dir, "log": tmp_path / "calls.log"}


def _make(site, *args):
    drop = ("MAKEFLAGS", "MAKELEVEL", "MFLAGS", "ENV", "CI", "TF_BUILD", "GITHUB_ACTIONS", "PYTHONPATH")
    env = {k: v for k, v in os.environ.items() if k not in drop and not k.startswith("DATABRICKS_")}
    env.update(PATH=f"{site['bin']}:{env['PATH']}", CALL_LOG=str(site["log"]), PYTHONDONTWRITEBYTECODE="1")
    return subprocess.run(["make", "--no-print-directory", "-C", str(site["repo"] / "aws"), *args],
                          text=True, capture_output=True, env=env, timeout=120)


@pytest.mark.parametrize("args", [("apply", "ENV=dev"), ("-j4", "apply", "ENV=dev"), ("apply-account",),
                                  ("import", "ENV=dev"), ("release", "ENV=dev"), ("sync-tags",),
                                  ("promote-to", "ENV=prod"), ("destroy", "ENV=dev")])
def test_a_mutating_target_refuses_before_any_recipe_when_a_package_is_missing(site, args):
    result = _make(site, *args)
    out = result.stdout + result.stderr
    assert result.returncode != 0, out
    assert REFUSAL in out, out
    assert "missing Python package(s): python-hcl2, databricks-sdk, pyyaml" in out and INSTALL in out, out
    assert not site["log"].exists(), site["log"].read_text()
    assert not (site["repo"] / "aws" / "envs").exists(), out


def test_the_guard_prerequisite_refuses_too(site):
    """Reached other than as a command-line goal (a $(MAKE) sub-target), the guard's prerequisite checks first."""
    result = _make(site, "_guard-not-databricks-compute")
    out = result.stdout + result.stderr
    assert result.returncode != 0, out
    assert REFUSAL not in out and INSTALL in out, out


def test_read_only_targets_do_not_need_the_packages(site):
    result = _make(site, "help")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "missing Python package" not in result.stdout + result.stderr


def test_the_guard_takes_the_preflight_as_a_prerequisite():
    text = (SHARED / "Makefile.shared").read_text()
    assert re.search(r"^_guard-not-databricks-compute: _check-deps$", text, re.M)
    assert re.search(r'^_check-deps:\n\t@python3 "\$\(SHARED_ROOT\)/scripts/check_deps\.py"$', text, re.M)


# -- the scheduled job installs the same pins ------------------------------------------

def _lock_pins():
    return {m.group(1).lower(): m.group(2) for m in
            re.finditer(r"^([A-Za-z0-9_.-]+)==([^\s;\\]+)", (SHARED / "requirements.lock").read_text(), re.M)}


@pytest.mark.parametrize("root", ["data_access", "workspace"])
def test_the_scheduled_job_dependencies_are_the_manifest_pins(root):
    with open(SHARED / "roots" / root / "scheduled_governance.tf") as handle:
        variables = hcl2.load(handle)["variable"]
    default = next(v["scheduled_governance_dependencies"]["default"] for v in variables
                   if "scheduled_governance_dependencies" in v)
    pins = dict(re.fullmatch(r"([A-Za-z0-9_.-]+)==(\S+)", spec).groups() for spec in default)
    assert set(check_deps.pinned()) <= set(pins), (default, check_deps.pinned())
    lock = _lock_pins()
    assert {name: lock.get(name) for name in pins} == pins, default


def test_the_documented_scheduled_job_default_matches_the_roots():
    with open(SHARED / "roots" / "workspace" / "scheduled_governance.tf") as handle:
        variables = hcl2.load(handle)["variable"]
    default = next(v["scheduled_governance_dependencies"]["default"] for v in variables
                   if "scheduled_governance_dependencies" in v)
    listed = "[" + ", ".join(f'"{spec}"' for spec in default) + "]"
    assert f"`{listed}`" in (ROOT / "REFERENCE.md").read_text()
    assert f"# scheduled_governance_dependencies = {listed}" in (
        SHARED / "scheduled_governance.auto.tfvars.example").read_text()


# -- install guidance names the manifest -------------------------------------------------

# Optional LLM providers for legacy generate; not GenieRails dependencies, so not in the manifest.
OPTIONAL = {"anthropic", "openai"}


def test_install_guidance_points_at_the_manifest():
    sources = [p for p in [*ROOT.glob("*.md"), *SHARED.rglob("*.py"), *SHARED.rglob("*.md"), *SHARED.rglob("*.sh"),
                           SHARED / "Makefile.shared", *ROOT.glob("*/Makefile")]
               if "tests" not in p.relative_to(ROOT).parts and ".terraform" not in p.parts]
    assert len(sources) > 100
    direct = []
    for path in sources:
        for number, line in enumerate(path.read_text(errors="replace").splitlines(), 1):
            for match in re.finditer(r"pip3? install\s+(?:(?!-r\b)--?[\w-]+\s+)*['\"]?([A-Za-z0-9_][\w.-]*)", line):
                if match.group(1) not in OPTIONAL:
                    direct.append(f"{path.relative_to(ROOT)}:{number}: {line.strip()}")
    assert direct == [], "\n".join(direct)


@pytest.mark.parametrize(("line", "flagged"), [
    ("pip install python-hcl2", True), ("  pip install 'python-hcl2>=7.3.1,<8'", True),
    ("pip install --quiet boto3", True), ("pip install -r shared/requirements.txt", False),
    ("python3 -m pip install --require-hashes -r shared/requirements.lock", False),
])
def test_the_guidance_scan_tells_direct_installs_from_the_manifest(line, flagged):
    found = re.search(r"pip3? install\s+(?:(?!-r\b)--?[\w-]+\s+)*['\"]?([A-Za-z0-9_][\w.-]*)", line)
    assert bool(found) is flagged, line
