"""Each shared/scripts module loads once, as ``scripts.<name>``.

Imported both flat (``import state_layout``) and as ``scripts.state_layout``,
one file becomes two module objects: their globals diverge and a monkeypatch
on one misses code that uses the other. Code under shared/ imports its
siblings as ``scripts.<name>`` (or relatively, inside the package); only the
run-by-path branch of the scripts/_shared_path.py bootstrap imports flat.
"""
import ast
import json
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
                  if name.split(".")[0] in SIBLINGS and name != "_shared_path"]
    return found


def test_shared_code_never_imports_a_scripts_sibling_flat():
    # examples/legacy demos are standalone by-path scripts that never import scripts.*.
    paths = [p for p in SHARED.rglob("*.py")
             if not {"tests", "legacy", "__pycache__"} & set(p.relative_to(SHARED).parts)]
    found = [hit for path in sorted(paths) for hit in _flat_sibling_imports(path)]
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


@pytest.mark.parametrize("script", ["check_env.py", "release_gate.py", "move_scheduled_job.py", "commit_envs.py"])
def test_a_script_run_by_path_loads_its_siblings_once(script):
    # Run by path, the script itself imports the bootstrap flat (only scripts/
    # is on sys.path then); that stateless helper is the one expected twin.
    twice = _loaded_twice("by-path", str(SHARED), str(SCRIPTS / script), *ENTRY_POINTS)
    assert set(twice) <= {"_shared_path"}
