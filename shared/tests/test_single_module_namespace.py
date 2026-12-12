"""Each shared/scripts module loads once, as ``scripts.<name>``.

Imported both flat (``import state_layout``) and as ``scripts.state_layout``,
one file becomes two module objects: their globals diverge and a monkeypatch
on one misses code that uses the other. Code under shared/ imports its
siblings as ``scripts.<name>`` (or relatively, inside the package), and the
scripts/_shared_path.py bootstrap itself is only ever imported as
``scripts._shared_path``: a script run by path puts shared/ on sys.path first.
"""
import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SHARED = Path(__file__).resolve().parents[1]
SCRIPTS = SHARED / "scripts"
SIBLINGS = ({p.stem for p in SCRIPTS.glob("*.py")} - {"__init__"}
            | {p.name for p in SCRIPTS.iterdir() if (p / "__init__.py").is_file()})

ENTRY_POINTS = [
    "scripts.check_env", "scripts.release_gate", "scripts.state_layout", "scripts.approval",
    "scripts.migration", "scripts.commit_envs", "scripts.env_status", "scripts.release_loop",
    "scripts.runtime_overlay", "scripts.agent_coverage", "scripts.genie_adopt_preflight",
    "scripts.ci_guard", "scripts.remap_generated_config", "scripts.bootstrap_pipelines",
    "scripts.auth_configured", "scripts.saved_settings", "scripts.footprint", "scripts.weakening",
    "scripts.reader_inventory", "scripts.environment_lock", "scripts.check_deps",
]

_PROBE = """
import importlib, json, runpy, sys
mode, shared, modules = sys.argv[1], sys.argv[2], sys.argv[3:]
if mode == "by-path":
    script, modules = modules[0], modules[1:]
    sys.path[0] = shared + "/scripts"
    runpy.run_path(script, run_name="__by_path_probe__")
else:
    sys.path[:0] = [shared] + ([shared + "/scripts"] if mode == "pytest" else [])
for name in modules:
    importlib.import_module(name)
print(json.dumps(sorted(n for n in sys.modules if "scripts." + n in sys.modules)))
"""


def _flat_sibling_imports(path: Path) -> list[str]:
    found = []
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module]
        elif isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        else:
            continue
        found += [f"{path.relative_to(SHARED)}:{node.lineno}: {name}" for name in names
                  if name.split(".")[0] in SIBLINGS]
    return found


def test_shared_code_never_imports_a_scripts_sibling_flat():
    # examples/legacy demos are standalone by-path scripts that never import scripts.*.
    paths = [p for p in SHARED.rglob("*.py")
             if not {"tests", "legacy", "__pycache__"} & set(p.relative_to(SHARED).parts)]
    found = [hit for path in sorted(paths) for hit in _flat_sibling_imports(path)]
    assert found == []


def test_nothing_imports_the_bootstrap_flat():
    paths = [p for p in SHARED.rglob("*.py") if "__pycache__" not in p.parts]
    found = [hit for path in sorted(paths) for hit in _flat_sibling_imports(path)
             if hit.endswith((": _shared_path", ": _shared_path.ensure"))]
    assert found == []


def test_tests_never_import_a_scripts_sibling_flat():
    found = [hit for path in sorted((SHARED / "tests").glob("*.py")) for hit in _flat_sibling_imports(path)]
    assert found == []


def _loaded_twice(*args: str) -> list[str]:
    result = subprocess.run([sys.executable, "-I", "-c", _PROBE, *args], cwd=SHARED.parent.parent,
                            capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.splitlines()[-1])


@pytest.mark.parametrize("mode", ["package", "pytest"],
                         ids=["only-shared-on-path", "shared-and-scripts-on-path"])
def test_entry_points_load_each_module_once(mode):
    assert _loaded_twice(mode, str(SHARED), *ENTRY_POINTS) == []


BOOTSTRAPPED = sorted(p.name for p in SCRIPTS.glob("*.py")
                      if "from scripts import _shared_path" in p.read_text() and p.name != "_shared_path.py")
REAL_RUNS = ["check_env.py", "release_gate.py", "move_scheduled_job.py", "commit_envs.py"]

# Reports, as the interpreter exits, every module loaded under both x and scripts.x.
_SITECUSTOMIZE = """
import atexit, json, os, sys
def _report():
    with open(os.environ["MODULE_PAIRS_OUT"], "w") as out:
        json.dump(sorted(n for n in sys.modules if "scripts." + n in sys.modules), out)
atexit.register(_report)
"""


def test_bootstrapped_scripts_found():
    assert set(REAL_RUNS) <= set(BOOTSTRAPPED) and len(BOOTSTRAPPED) > 40


@pytest.mark.parametrize("script", BOOTSTRAPPED)
def test_a_script_run_by_path_loads_each_module_once(script):
    # The script's module code runs as it does under `python3 shared/scripts/<script>`
    # (only scripts/ on sys.path), then the entry points load; nothing may be twinned,
    # including the _shared_path bootstrap the script had to import flat.
    assert _loaded_twice("by-path", str(SHARED), str(SCRIPTS / script), *ENTRY_POINTS) == []


@pytest.mark.parametrize("script", REAL_RUNS)
def test_a_real_by_path_run_loads_each_module_once(script, tmp_path):
    hook = tmp_path / "hook"
    hook.mkdir()
    (hook / "sitecustomize.py").write_text(_SITECUSTOMIZE)
    out = tmp_path / "pairs.json"
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH" and not k.startswith("GENIERAILS_")}
    env.update(PYTHONPATH=str(hook), MODULE_PAIRS_OUT=str(out))
    subprocess.run([sys.executable, str(SCRIPTS / script), "--help"], cwd=tmp_path, env=env,
                   capture_output=True, text=True, timeout=120)
    assert json.loads(out.read_text()) == []


# Several scripts' module code run by path in ONE interpreter, then the bootstrap
# module object is inspected: one object, a consistent identity, reloadable, picklable.
_ONE_INTERPRETER = """
import gc, importlib, json, pickle, runpy, sys, types
scripts_dir, helper_file, scripts = sys.argv[1], sys.argv[2], sys.argv[3:]
sys.path[0] = scripts_dir
for script in scripts:
    runpy.run_path(script, run_name="__by_path_probe__")
import scripts._shared_path as helper
objects = [o for o in gc.get_objects() if isinstance(o, types.ModuleType)
           and getattr(o, "__file__", None) == helper_file]
report = {"objects": len(objects), "name": helper.__name__, "spec": helper.__spec__.name,
          "func_module": helper.ensure.__module__,
          "pairs": sorted(n for n in sys.modules if "scripts." + n in sys.modules)}
try:
    importlib.reload(helper)
    report["reload"] = "ok"
except Exception as exc:
    report["reload"] = repr(exc)
try:
    pickle.loads(pickle.dumps(helper.ensure))
    report["pickle"] = "ok"
except Exception as exc:
    report["pickle"] = repr(exc)
print(json.dumps(report))
"""


def test_scripts_run_by_path_in_one_interpreter_share_one_bootstrap_module():
    result = subprocess.run([sys.executable, "-I", "-c", _ONE_INTERPRETER, str(SCRIPTS),
                             str(SCRIPTS / "_shared_path.py"), *(str(SCRIPTS / s) for s in REAL_RUNS)],
                            cwd=SHARED.parent.parent, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout.splitlines()[-1]) == {
        "objects": 1, "name": "scripts._shared_path", "spec": "scripts._shared_path",
        "func_module": "scripts._shared_path", "pairs": [], "reload": "ok", "pickle": "ok"}
