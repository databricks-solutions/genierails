import copy
import json
import sys
from pathlib import Path

import hcl2
import pytest

import validate_abac
import treatment_derivation
from sensitivity_source import ClassificationSource
from scripts.audit_schema_drift import build_rulebook, find_uncovered_tags
from tag_vocabulary import TagVocabularyRegistry
from treatment_derivation import derive_treatment_model, load_treatment_config

SCRIPTS = Path(__file__).parents[1] / "scripts"
from scripts import scaffold_treatments as scaffold_module  # noqa: E402
from scripts import derive_assignments as derive_module  # noqa: E402
from scripts.scaffold_treatments import main, scaffold  # noqa: E402


def _fixture(tmp_path, marker="class.biometric", marker_entity="cat.sch.people.biometric"):
    config = tmp_path / "treatment_config.json"
    config.write_text(json.dumps({
        "tag_key": "gr_treatment",
        "description": "test treatments",
        "treatments": [
            {
                "value": "redact", "masking_function": "mask_redact",
                "sources": [["pii_level", "redacted"]],
            },
            {
                "value": "email_partial", "masking_function": "mask_email",
                "sources": [["pii_level", "masked_email"]],
                "class_labels": ["class.email"],
            },
        ],
    }, indent=2))
    vocabulary = tmp_path / "tag_vocabulary_registry.json"
    vocabulary.write_text(json.dumps({"families": {"gr_treatment": {
        "canonical_key": "gr_treatment", "description": "test",
        "canonical_values": ["redact", "email_partial"],
        "key_aliases": [], "value_aliases": {},
    }}}))
    tfvars = tmp_path / "abac.auto.tfvars"
    tfvars.write_text(f'''tag_policies = [
  {{ key = "pii_level", description = "PII", values = ["masked_email"] }}
]
tag_assignments = [
  {{ entity_type = "columns", entity_name = "cat.sch.people.email", tag_key = "pii_level", tag_value = "masked_email" }}
# gr.classification_unmapped: {marker_entity}|{marker}
]
fgac_policies = [
  {{ name = "email", policy_type = "POLICY_TYPE_COLUMN_MASK", catalog = "cat", to_principals = ["account users"], match_condition = "hasTagValue('gr_treatment', 'email_partial')", match_alias = "email_partial", function_name = "mask_email", function_catalog = "cat", function_schema = "security" }}
]
''')
    sql = tmp_path / "masking_functions.sql"
    sql.write_text('''CREATE OR REPLACE FUNCTION mask_redact(input STRING)
RETURNS STRING RETURN CASE WHEN input IS NULL THEN NULL ELSE '[REDACTED]' END;
CREATE OR REPLACE FUNCTION mask_email(input STRING) RETURNS STRING RETURN input;
''')
    return tfvars, sql, config, vocabulary


def test_scaffold_adds_reviewed_redact_stub_treatment_mapping_and_coverage(tmp_path, monkeypatch):
    tfvars, sql, config_path, vocabulary = _fixture(tmp_path)
    before = json.loads(config_path.read_text())["treatments"]

    added = scaffold(tfvars, sql, config_path, vocabulary)

    assert added == [{
        "label": "class.biometric", "semantic": "biometric",
        "value": "biometric_redacted", "function": "mask_biometric_redact",
        "added": True,
    }]
    raw = json.loads(config_path.read_text())
    assert raw["treatments"][0] == before[0]
    assert raw["treatments"][2] == before[1]
    treatment = raw["treatments"][1]
    assert treatment["class_labels"] == ["class.biometric"]
    assert treatment["value"] == "biometric_redacted"
    assert treatment["masking_function"] == "mask_biometric_redact"
    assert treatment["udf_body"] == "CASE WHEN input IS NULL THEN NULL ELSE '[REDACTED]' END"
    assert "REVIEW" in treatment["review"]
    family = json.loads(vocabulary.read_text())["families"]["gr_treatment"]
    assert "biometric_redacted" in family["canonical_values"]
    assert "REVIEW" in family["review_values"]["biometric_redacted"]
    sql_text = sql.read_text()
    assert "-- REVIEW: auto-scaffolded for class.biometric" in sql_text
    assert "CREATE OR REPLACE FUNCTION mask_biometric_redact(input STRING)" in sql_text
    assert "ELSE '[REDACTED]'" in sql_text

    tfvars_text = tfvars.read_text()
    assert "classification_unmapped" not in tfvars_text
    cfg = hcl2.loads(tfvars_text)
    assert any(
        item.get("entity_name") == "cat.sch.people.biometric"
        and item.get("tag_key") == "gr_treatment"
        and item.get("tag_value") == "biometric_redacted"
        for item in cfg["tag_assignments"]
    )
    monkeypatch.setattr(
        validate_abac, "load_treatment_config", lambda: load_treatment_config(config_path)
    )
    monkeypatch.setattr(
        validate_abac, "REGISTRY", TagVocabularyRegistry.load_default()
    )
    result = validate_abac.ValidationResult()
    validate_abac.validate_coverage_gate(
        cfg, {"mask_email", "mask_biometric_redact"}, tfvars_text, result,
    )
    assert result.passed, result.errors
    assert not any("detected tags with no mapping/rule" in e for e in result.errors)


def test_scaffold_is_idempotent(tmp_path):
    tfvars, sql, config, vocabulary = _fixture(tmp_path)
    scaffold(tfvars, sql, config, vocabulary)
    snapshot = (tfvars.read_text(), sql.read_text(), config.read_text(), vocabulary.read_text())

    assert scaffold(tfvars, sql, config, vocabulary) == []
    assert (tfvars.read_text(), sql.read_text(), config.read_text(), vocabulary.read_text()) == snapshot
    assert sql.read_text().count("CREATE OR REPLACE FUNCTION mask_biometric_redact") == 1


def test_prod_live_unmapped_fallback_scaffolds_shared_rulebook_and_becomes_mapped(
    tmp_path, monkeypatch,
):
    tfvars, sql, config_path, vocabulary = _fixture(tmp_path)
    # Promotion/remap erased both assignments and offline markers.
    tfvars.write_text("tag_policies = []\ntag_assignments = []\nfgac_policies = []\n")
    auth = tmp_path / "auth.auto.tfvars"
    env = tmp_path / "env.auto.tfvars"
    auth.write_text('databricks_workspace_host = "https://unused.invalid"\n')
    env.write_text('governance_mode = "legacy"\nuc_catalog = "prod"\nuc_tables = ["sales.customers"]\n')
    native = ClassificationSource(tag_rows=[
        ("prod", "sales", "customers", "secret", "class.future_secret", ""),
    ], mapping={})
    monkeypatch.setattr(
        scaffold_module, "_fetch_live_classification_source", lambda *a, **k: native,
    )
    monkeypatch.setattr(
        derive_module, "_fetch_live_classification_source", lambda *a, **k: native,
    )
    monkeypatch.setattr(
        derive_module, "load_treatment_config", lambda: load_treatment_config(config_path),
    )
    with pytest.raises(
        derive_module.NativeClassificationRequiredError,
        match=r"unmapped class\.\* findings",
    ):
        derive_module.derive_assignments(tfvars, auth, env)

    actions = scaffold(
        tfvars, sql, config_path, vocabulary, auth_path=auth, env_path=env,
    )

    assert actions[0]["label"] == "class.future_secret"
    assert actions[0]["added"] is True
    treatment = next(
        item for item in json.loads(config_path.read_text())["treatments"]
        if "class.future_secret" in item.get("class_labels", [])
    )
    assert treatment["value"] == "future_secret_redacted"
    assert "REVIEW" in treatment["review"]
    assert "ELSE '[REDACTED]'" in treatment["udf_body"]

    # A fresh certify-time source loads the newly shared mapping, so the same
    # prod-only class semantic is no longer reported as unmapped.
    refreshed = ClassificationSource(tag_rows=[
        ("prod", "sales", "customers", "secret", "class.future_secret", ""),
    ], mapping={"future_secret": ("gr_treatment", treatment["value"])})
    assert refreshed.unmapped_columns(sorted(refreshed.classified_columns())) == []
    assert refreshed.findings_for(sorted(refreshed.classified_columns()))[0].as_assignment() == {
        "entity_type": "columns",
        "entity_name": "prod.sales.customers.secret",
        "tag_key": "gr_treatment",
        "tag_value": "future_secret_redacted",
    }
    monkeypatch.setattr(
        derive_module, "_fetch_live_classification_source", lambda *a, **k: refreshed,
    )
    # Re-promotion replaces prod assignments; reviewed policies/functions remain.
    tfvars.write_text(scaffold_module._replace_bracket_section(
        tfvars.read_text(), "tag_assignments", [],
    ))
    assert derive_module.derive_assignments(tfvars, auth, env) == 1

    snapshot = (tfvars.read_text(), sql.read_text(), config_path.read_text(), vocabulary.read_text())
    monkeypatch.setattr(
        scaffold_module, "_fetch_live_classification_source", lambda *a, **k: refreshed,
    )
    assert scaffold(
        tfvars, sql, config_path, vocabulary, auth_path=auth, env_path=env,
    ) == []
    assert (tfvars.read_text(), sql.read_text(), config_path.read_text(), vocabulary.read_text()) == snapshot


def test_live_scaffold_uses_imported_discovered_tables(tmp_path, monkeypatch):
    auth = tmp_path / "auth.auto.tfvars"
    env = tmp_path / "env.auto.tfvars"
    discovered_dir = tmp_path / "data_access"
    discovered_dir.mkdir()
    auth.write_text('databricks_workspace_host = "https://unused.invalid"\n')
    env.write_text('uc_tables = []\ngenie_spaces = [{ genie_space_id = "agent" }]\n')
    (discovered_dir / "discovered_uc_tables.auto.tfvars").write_text(
        'discovered_uc_tables = ["cat.sch.imported"]\n'
    )
    native = ClassificationSource(tag_rows=[
        ("cat", "sch", "imported", "secret", "class.future_secret", ""),
    ], mapping={})
    seen = {}

    def fake_fetch(table_refs, *_args, **_kwargs):
        seen["table_refs"] = table_refs
        return native

    monkeypatch.setattr(scaffold_module, "_fetch_live_classification_source", fake_fetch)

    assert scaffold_module._live_unmapped_markers(auth, env) == [
        ("cat.sch.imported.secret", "class.future_secret", "future_secret")
    ]
    assert seen["table_refs"] == ["cat.sch.imported"]


def test_scaffold_does_not_touch_already_mapped_label(tmp_path):
    tfvars, sql, config, vocabulary = _fixture(
        tmp_path, marker="class.email", marker_entity="cat.sch.people.work_email",
    )
    static_snapshot = (sql.read_text(), config.read_text(), vocabulary.read_text())
    original_treatments = copy.deepcopy(json.loads(config.read_text())["treatments"])

    assert scaffold(tfvars, sql, config, vocabulary) == [{
        "label": "class.email", "semantic": "email",
        "value": "email_partial", "function": "mask_email", "added": False,
    }]
    assert (sql.read_text(), config.read_text(), vocabulary.read_text()) == static_snapshot
    assert json.loads(config.read_text())["treatments"] == original_treatments
    rendered = tfvars.read_text()
    assert "classification_unmapped" not in rendered
    parsed = hcl2.loads(rendered)
    assert any(
        item.get("entity_name") == "cat.sch.people.work_email"
        and item.get("tag_key") == "gr_treatment"
        and item.get("tag_value") == "email_partial"
        for item in parsed["tag_assignments"]
    )


@pytest.mark.parametrize("reverse_rows", [False, True])
def test_scaffolded_class_label_wins_over_weaker_mapped_label_in_any_row_order(
    tmp_path, reverse_rows,
):
    tfvars, sql, config_path, vocabulary = _fixture(tmp_path)
    scaffold(tfvars, sql, config_path, vocabulary)
    config = load_treatment_config(config_path)
    rows = [
        ("cat", "sch", "people", "work_email", "class.email", ""),
        ("cat", "sch", "people", "work_email", "class.biometric", ""),
    ]
    if reverse_rows:
        rows.reverse()
    source = ClassificationSource(tag_rows=rows, mapping={
        "email": ("pii_level", "masked_email"),
        "biometric": ("gr_treatment", "biometric_redacted"),
    })
    findings = source.findings_for(["cat.sch.people.work_email"])
    derived, _ = derive_treatment_model({
        "tag_policies": [],
        "tag_assignments": [finding.as_assignment() for finding in findings],
        "fgac_policies": [],
    }, config)

    treatments = [
        item["tag_value"] for item in derived["tag_assignments"]
        if item.get("tag_key") == "gr_treatment"
        and item.get("entity_name") == "cat.sch.people.work_email"
    ]
    assert treatments == ["biometric_redacted"]
    mask = next(
        item for item in derived["fgac_policies"]
        if "biometric_redacted" in item.get("match_condition", "")
    )
    assert mask["function_name"] == "mask_biometric_redact"


def test_existing_shared_mapping_is_applied_to_stale_env_marker_and_message_is_truthful(
    tmp_path, monkeypatch, capsys,
):
    tfvars, sql, config, vocabulary = _fixture(tmp_path)
    scaffold(tfvars, sql, config, vocabulary)  # env A configures class.biometric
    tfvars.write_text('''tag_policies = []
tag_assignments = []
fgac_policies = []
# gr.classification_unmapped: cat.sch.people.biometric_id|class.biometric
''')
    monkeypatch.setattr(sys, "argv", [
        "scaffold_treatments.py", "--tfvars", str(tfvars), "--sql", str(sql),
        "--treatment-config", str(config), "--tag-vocabulary", str(vocabulary),
    ])

    assert main() == 0
    output = capsys.readouterr().out
    assert "APPLIED EXISTING class.biometric" in output
    assert "No unmapped class.* tags found" not in output
    rendered = tfvars.read_text()
    assert "classification_unmapped" not in rendered
    parsed = hcl2.loads(rendered)
    assert any(
        item.get("entity_name") == "cat.sch.people.biometric_id"
        and item.get("tag_key") == "gr_treatment"
        and item.get("tag_value") == "biometric_redacted"
        for item in parsed["tag_assignments"]
    )


def test_scaffolded_native_label_is_covered_by_audit_rulebook(tmp_path, monkeypatch):
    tfvars, sql, config_path, vocabulary = _fixture(tmp_path)
    scaffold(tfvars, sql, config_path, vocabulary)
    config = load_treatment_config(config_path)
    monkeypatch.setattr(treatment_derivation, "load_treatment_config", lambda: config)
    generated = hcl2.loads(tfvars.read_text())
    rulebook = build_rulebook(
        generated["tag_policies"], generated["fgac_policies"],
    )
    applied = [{
        "catalog": "cat", "schema": "sch", "table": "people",
        "column": "biometric", "tag_key": "class.biometric", "tag_value": "",
    }]

    assert rulebook["class_treatments"]["biometric"] == "biometric_redacted"
    assert find_uncovered_tags(applied, rulebook) == []
