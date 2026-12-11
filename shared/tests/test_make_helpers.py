import json
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import make_helpers


SCRIPT = Path(make_helpers.__file__)


def run_helper(*args, input_text=None):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *map(str, args)],
        input=input_text,
        text=True,
        capture_output=True,
    )


def test_governance_mode_defaults_deterministically(tmp_path):
    path = tmp_path / "env.auto.tfvars"
    path.write_text('promote_from = "qa"\n')
    result = run_helper("governance-mode", path)
    assert (result.returncode, result.stdout, result.stderr) == (0, "deterministic\n", "")


def test_governance_mode_preserves_explicit_legacy(tmp_path):
    path = tmp_path / "env.auto.tfvars"
    path.write_text('governance_mode = "legacy"\n')
    assert run_helper("governance-mode", path).stdout == "legacy\n"
    assert run_helper("is-deterministic", path).stdout == "0\n"


def test_validate_sections_preserves_message_order_and_exit_code(tmp_path):
    path = tmp_path / "abac.auto.tfvars"
    path.write_text("tag_policies = { one = {} }\ngroup_members = { two = [] }\n")
    result = run_helper(
        "validate-sections", path,
        "--forbid", "group_members", "--forbid", "tag_policies",
        "--message", "Bad: ", "--hint", "Try again.",
    )
    assert result.returncode == 1
    assert result.stdout == "Bad: group_members, tag_policies\nTry again.\n"
    assert result.stderr == ""


def test_strip_deterministic_defaults(tmp_path):
    path = tmp_path / "env.auto.tfvars"
    path.write_text(
        "before\n# GENIERAILS_DETERMINISTIC_DEFAULTS_BEGIN\nremove\n"
        "# GENIERAILS_DETERMINISTIC_DEFAULTS_END\n\nkeep\n"
    )
    assert run_helper("strip-deterministic-defaults", path).returncode == 0
    assert path.read_text() == "before\nkeep\n"


@pytest.mark.parametrize(
    ("config", "state", "expected"),
    [
        ('genie_space_title = "A"\n', {}, "1\n"),
        ("", {"resources": [{"name": "genie_space.main"}]}, "1\n"),
        ("", {"resources": []}, "0\n"),
    ],
)
def test_has_agents_reads_config_and_stdin_state(tmp_path, config, state, expected):
    path = tmp_path / "env.auto.tfvars"
    path.write_text(config)
    result = run_helper("has-agents", path, input_text=json.dumps(state))
    assert (result.returncode, result.stdout) == (0, expected)


def test_json_and_state_pipeline_helpers(tmp_path):
    phases = tmp_path / "phases.json"
    phases.write_text(json.dumps({"final": True, "steps": [{"phase": "grant", "changes": [1]}]}))
    assert run_helper("json-final", phases).stdout == "1\n"
    assert run_helper("saved-grant-changes", phases).stdout == "1\n"
    assert run_helper("state-key", input_text='module.x["key"]\n').stdout == "key\n"
    assert run_helper("filter-lines", r"^keep\[", input_text="drop\n keep[0] \n").stdout == "keep[0]\n"


def test_append_import_record_and_catalog_map_flags(tmp_path):
    path = tmp_path / "imports.jsonl"
    assert run_helper("append-import-record", path, "addr", "catalogs/c/config").returncode == 0
    assert json.loads(path.read_text()) == {
        "kind": "import", "layer": "data_access", "address": "addr", "id": "catalogs/c/config"
    }
    assert run_helper("catalog-map-flags", "a=b, ignored, c=d").stdout == "--map a=b --map c=d\n"


def test_makefile_has_no_inline_python_and_one_phony_declaration():
    text = (SCRIPT.parents[1] / "Makefile.shared").read_text()
    assert "python3 -c" not in text
    phony = [line for line in text.splitlines() if line.startswith(".PHONY:")]
    assert len(phony) == 1
    assert "_check-deps" in phony[0].split()
