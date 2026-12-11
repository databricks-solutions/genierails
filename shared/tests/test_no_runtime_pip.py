"""GenieRails never pip-installs at import or run time; shared/requirements*.txt pin what it needs.

A missing package stops the command with the install command for the manifest
instead of an unpinned `pip install` into whatever Python happens to run make.
"""

import ast
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

SHARED = Path(__file__).resolve().parents[1]
MANIFESTS = ("requirements.txt", "requirements-dev.txt", "requirements-integration.txt")

# Run in a child so the import is fresh. Any subprocess/exec that names pip is logged.
_WATCH_PIP = """
import os, subprocess, sys
log = os.environ["PIP_CALL_LOG"]
def _note(args):
    text = " ".join(map(str, args)) if isinstance(args, (list, tuple)) else str(args)
    if "pip" in text.split() or " pip " in f" {text} ":
        with open(log, "a") as handle:
            handle.write(text + "\\n")
_popen_init = subprocess.Popen.__init__
def _init(self, args, *a, **k):
    _note(args)
    return _popen_init(self, args, *a, **k)
subprocess.Popen.__init__ = _init
_system = os.system
os.system = lambda cmd: (_note(cmd), _system(cmd))[1]
sys.path.insert(0, os.environ["SHARED"])
for name in sys.argv[1:]:
    __import__(name)
print("imported")
"""


def _import_in_child(tmp_path, *modules, pythonpath=()):
    log = tmp_path / "pip.log"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATABRICKS_", "PIP_"))}
    env.update(PIP_CALL_LOG=str(log), SHARED=str(SHARED), PIP_NO_INDEX="1", PIP_REQUIRE_VIRTUALENV="1",
               PYTHONPATH=os.pathsep.join([*map(str, pythonpath), env.get("PYTHONPATH", "")]),
               PYTHONDONTWRITEBYTECODE="1")
    result = subprocess.run([sys.executable, "-c", _WATCH_PIP, *modules], cwd=tmp_path, env=env,
                            text=True, capture_output=True, timeout=120)
    return result, log.read_text().splitlines() if log.exists() else []


def test_importing_generate_abac_and_deploy_masking_functions_runs_no_pip(tmp_path):
    pytest.importorskip("databricks.sdk.useragent")
    result, pip_calls = _import_in_child(tmp_path, "generate_abac", "deploy_masking_functions")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "imported" in result.stdout
    assert pip_calls == [], pip_calls


def test_a_missing_package_is_refused_with_the_requirements_install_command(tmp_path):
    """databricks.sdk shadowed by a package that fails to import: no pip, a clear refusal."""
    fake = tmp_path / "fake"
    (fake / "databricks" / "sdk").mkdir(parents=True)
    (fake / "databricks" / "__init__.py").write_text("")
    (fake / "databricks" / "sdk" / "__init__.py").write_text("raise ImportError('not installed (test)')\n")
    for module in ("generate_abac", "deploy_masking_functions"):
        result, pip_calls = _import_in_child(tmp_path, module, pythonpath=[fake])
        assert result.returncode == 1, (module, result.stdout + result.stderr)
        assert "missing Python package(s): databricks-sdk" in result.stderr, result.stderr
        assert f"python3 -m pip install -r {SHARED / 'requirements.txt'}" in result.stderr, result.stderr
        assert "Traceback" not in result.stderr, result.stderr
        assert pip_calls == [], pip_calls


# Functions that start a process (subprocess.*, os.*, and the scripts' _run wrappers).
RUNNERS = {"run", "_run", "call", "check_call", "check_output", "Popen", "system", "execv", "execvp",
           "spawnv", "spawnvp", "run_command"}


def _pip_invocations(path):
    """Calls in path whose string arguments run pip install (["...", "-m", "pip", "install"] or "pip install ...")."""
    found = []
    for node in ast.walk(ast.parse(path.read_text(), str(path))):
        if not isinstance(node, ast.Call):
            continue
        func = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
        if func not in RUNNERS:
            continue
        strings = [n.value for arg in node.args for n in ast.walk(arg)
                   if isinstance(n, ast.Constant) and isinstance(n.value, str)]
        if ("pip" in strings and "install" in strings) or any(
                re.match(r"\s*(?:python3? -m )?pip3? install\b", s) for s in strings):
            found.append(f"{path}:{node.lineno}")
    return found


def test_no_shared_code_runs_pip_install():
    sources = [p for p in SHARED.rglob("*.py") if "tests" not in p.relative_to(SHARED).parts]
    assert len(sources) > 50
    calls = [hit for path in sorted(sources) for hit in _pip_invocations(path)]
    assert calls == [], calls


def test_the_scanner_finds_a_pip_install(tmp_path):
    sample = tmp_path / "probe.py"
    sample.write_text('import subprocess, sys\nsubprocess.check_call([sys.executable, "-m", "pip", "install", "x"])\n'
                      'subprocess.run("pip install y", shell=True)\nprint("pip install hint only")\n')
    assert len(_pip_invocations(sample)) == 2


def _pins(text):
    return {m.group(1).lower(): m.group(2)
            for m in re.finditer(r"^([A-Za-z0-9_.-]+)==([^\s;\\]+)", text, re.M)}


@pytest.mark.parametrize("manifest", MANIFESTS)
def test_each_manifest_pins_exactly_and_matches_its_lock(manifest):
    text = (SHARED / manifest).read_text()
    for line in text.splitlines():
        line = line.split("#", 1)[0].strip()
        if line and not line.startswith("-r "):
            assert re.fullmatch(r"[A-Za-z0-9_.-]+==\d[\w.]*", line), f"{manifest}: not an exact pin: {line}"
    lock = _pins((SHARED / manifest.replace(".txt", ".lock")).read_text())
    for name, version in _pins(text).items():
        assert lock.get(name) == version, f"{manifest}: {name}=={version}, lock has {lock.get(name)}"
    assert "--hash=sha256:" in (SHARED / manifest.replace(".txt", ".lock")).read_text()
