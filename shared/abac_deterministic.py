"""Deterministic governance output: computing the model from class.* tags and
writing it into the draft.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path

from hcl_text import (
    _find_bracket_section,
    _render_fgac_policy_block,
    _render_tag_assignment_block,
    _render_tag_policy_block,
    _replace_bracket_section,
)


def write_deterministic_model(tfvars_path: Path, sql_path: Path | None, model) -> bool:
    """Write a deterministic governance model over the generated config.

    Every column mask and treatment fact is replaced; unmapped classes are
    recorded as ``gr.classification_unmapped`` markers, which the coverage
    check reports so they block new access while their column is redacted
    for every tier by the fail-safe treatment. A column whose classes keep
    several partial treatments gets a ``gr.classification_mixed_partial``
    marker, so the coverage check blocks it if it ever keeps a partial version.
    """
    import hcl2
    from governance_policies import MIXED_PARTIAL_MARKER, UNMAPPED_MARKER, apply_model, replace_sql_library

    original = tfvars_path.read_text()
    updated_cfg = apply_model(hcl2.loads(original), model)
    text = re.sub(rf"^\s*(?:{re.escape(UNMAPPED_MARKER)}|{re.escape(MIXED_PARTIAL_MARKER)})[^\n]*\n?",
                  "", original, flags=re.MULTILINE)
    for section, render in (
        ("tag_policies", _render_tag_policy_block),
        ("tag_assignments", _render_tag_assignment_block),
        ("fgac_policies", _render_fgac_policy_block),
    ):
        items = [render(item) for item in updated_cfg.get(section) or []]
        if _find_bracket_section(text, section) is None:
            text = text.rstrip() + f"\n\n{section} = [\n]\n"
        text = _replace_bracket_section(text, section, items)
    markers = [f"{UNMAPPED_MARKER} {column}|class.{semantic}" for column, semantic in model.unmapped]
    markers += [f"{MIXED_PARTIAL_MARKER} {column}|{','.join(treatments)}"
                for column, treatments in model.mixed_partial]
    if markers:
        text = "\n".join(markers) + "\n" + text
    changed = text != original
    if changed:
        tfvars_path.write_text(text)
    if sql_path is not None:
        sql_text = sql_path.read_text() if sql_path.exists() else ""
        sql_updated = replace_sql_library(sql_text, model.functions_sql)
        if sql_updated != sql_text:
            sql_path.write_text(sql_updated)
            changed = True
    return changed


DETERMINISTIC_DRAFT_HEADER = (
    "# ============================================================================\n"
    "# GENERATED ABAC CONFIG (deterministic governance)\n"
    "# ============================================================================\n"
    "# Column masks and gr_treatment tags are computed from native class.* tags and\n"
    "# the mask library; Genie config is imported from the Genie API. No model is\n"
    "# called. Review, then: make rehearse ENV=<env>\n"
    "# ============================================================================\n\n"
)


def deterministic_model_for(
    env_cfg: dict, classification_source, ddl_text: str, *,
    columns: list[str] | None = None, env_dir: Path | None = None,
    refuse_ignored_raw_overrides: bool = False,
):
    """The deterministic model for the classified columns of the governed set.

    ``env_dir`` adds the env's adopted custom masks (envs/<env>/custom_masks/)
    to the mask library; an invalid one stops generation.
    """
    from deployer_identity import SETTING, validation_errors
    from governance_policies import DeterministicGovernanceError, build_model, column_types_from_ddl
    from scripts.custom_masks import effective_library

    # The committed deployer ID, never auth.auto.tfvars: the output is a
    # function of the commit (deployer_identity.py).
    errors = validation_errors({**env_cfg, "governance_mode": "deterministic"})
    if errors:
        raise DeterministicGovernanceError(f"{errors[0]} in env.auto.tfvars")
    return build_model(
        classification_source.classes_by_column(columns) if classification_source else {},
        column_types_from_ddl(ddl_text),
        env_cfg,
        deployer_principal=str(env_cfg[SETTING]),
        library=effective_library(env_dir),
        refuse_ignored_raw_overrides=refuse_ignored_raw_overrides,
    )
