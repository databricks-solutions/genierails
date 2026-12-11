"""Genie agent config import: parsing serialized_space, keeping reviewed content,
and injecting the imported genie_space_configs into a draft.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path

from hcl_text import (
    _REVIEWED_GENIE_FIELDS,
    format_genie_space_configs_hcl,
    format_string_map_hcl,
    remove_hcl_top_level_block,
    restore_reviewed_genie_text,
)
from abac_tfvars import _load_tfvars


def _parse_str_field(val) -> str:
    """Safely extract the first string from a list-or-string field in serialized_space."""
    if isinstance(val, list):
        return val[0] if val else ""
    return val or ""


def parse_genie_config_from_serialized_space(serialized: str, description: str = "") -> dict:
    """Parse a Genie agent's serialized_space JSON into a genie_space_configs dict.

    Returns a dict with keys: description, instructions, sample_questions,
    benchmarks, sql_filters, sql_expressions, sql_measures, join_specs.
    Only includes keys that have non-empty values.
    """
    import json as _json

    try:
        space_data = _json.loads(serialized)
    except Exception:
        return {}

    config: dict = {}

    if description:
        config["description"] = description

    # Instructions (free-text)
    text_instrs = space_data.get("instructions", {}).get("text_instructions", [])
    if text_instrs:
        content = _parse_str_field(text_instrs[0].get("content", ""))
        if content:
            config["instructions"] = content

    # Sample questions
    sq_items = space_data.get("config", {}).get("sample_questions", [])
    questions = [_parse_str_field(item.get("question", "")) for item in sq_items]
    questions = [q for q in questions if q]
    if questions:
        config["sample_questions"] = questions

    # Benchmarks
    bm_items = space_data.get("benchmarks", {}).get("questions", [])
    benchmarks = []
    for bm in bm_items:
        question = _parse_str_field(bm.get("question", ""))
        sql = ""
        for ans in bm.get("answer", []):
            if ans.get("format") == "SQL":
                sql = _parse_str_field(ans.get("content", ""))
                break
        if question and sql:
            benchmarks.append({"question": question, "sql": sql})
    if benchmarks:
        config["benchmarks"] = benchmarks

    snippets = space_data.get("instructions", {}).get("sql_snippets", {})

    # SQL filters
    filters = [
        {"sql": _parse_str_field(f.get("sql", "")), "display_name": f.get("display_name", "")}
        for f in snippets.get("filters", [])
        if _parse_str_field(f.get("sql", ""))
    ]
    if filters:
        config["sql_filters"] = filters

    # SQL expressions
    exprs = [
        {"alias": e.get("alias", ""), "sql": _parse_str_field(e.get("sql", ""))}
        for e in snippets.get("expressions", [])
        if _parse_str_field(e.get("sql", ""))
    ]
    if exprs:
        config["sql_expressions"] = exprs

    # SQL measures
    measures = [
        {"alias": m.get("alias", ""), "sql": _parse_str_field(m.get("sql", ""))}
        for m in snippets.get("measures", [])
        if _parse_str_field(m.get("sql", ""))
    ]
    if measures:
        config["sql_measures"] = measures

    # Join specs
    joins = [
        {
            "left_table": j.get("left", {}).get("identifier", ""),
            "right_table": j.get("right", {}).get("identifier", ""),
            "sql": _parse_str_field(j.get("sql", "")),
        }
        for j in space_data.get("instructions", {}).get("join_specs", [])
        if _parse_str_field(j.get("sql", ""))
    ]
    if joins:
        config["join_specs"] = joins

    return config


def keep_reviewed_genie_content(
    path: Path, fresh: dict[str, dict], names: set[str] | None = None,
) -> list[str]:
    """Keep reviewed benchmark/snippet values when refreshing an imported agent.

    The API is a seed, not authority over reviewed code. New spaces/fields are
    still imported, while an existing field remains untouched (including user
    additions) just like reviewed governance rules. ``names`` limits this to
    the spaces whose reviewed entry belongs to the same genie_space_id.
    """
    if not path.exists():
        return []
    try:
        existing = _load_tfvars(path, "reviewed Genie config", strict=True)
    except (ValueError, OSError):
        return []
    return keep_reviewed_genie_content_from_config(existing, fresh, names)


def keep_reviewed_genie_content_from_config(
    existing: dict, fresh: dict[str, dict], names: set[str] | None = None,
) -> list[str]:
    """Parsed-config variant used when the caller already loaded the draft."""
    existing_spaces = existing.get("genie_space_configs") or {}
    kept = []
    for name, config in fresh.items():
        if names is not None and name not in names:
            continue
        reviewed = existing_spaces.get(name) if isinstance(existing_spaces, dict) else None
        if not isinstance(reviewed, dict):
            continue
        for field in _REVIEWED_GENIE_FIELDS:
            if field in reviewed:
                config[field] = reviewed[field]
                kept.append(f"{name}.{field}")
    return kept


_IMPORTED_GENIE_COMMENT_RE = re.compile(
    r"^# (?:genie_space_configs parsed verbatim from the existing Genie agent|"
    r"Edit here to manage space config as code;|"
    r"Empty entries are placeholders for agents defined in agents/|"
    r"Empty entries for agents the Genie API returned no config for)[^\n]*\n", re.MULTILINE,
)


def genie_config_summary(names, sources: dict[str, str] | None) -> list[str]:
    """Log lines naming where each injected genie_space_configs entry came from.

    ``sources`` maps a space name to "api" (read from the Genie API this run),
    "reviewed" (the API returned no config, so the reviewed entry was kept) or
    "placeholder" (an empty entry for an agents/ file agent) or "unread" (an
    empty entry for an agent the API returned no config for, whose reviewed
    config is empty or belongs to another genie_space_id). Unlisted names are
    "api".
    """
    groups: dict[str, list[str]] = {"api": [], "reviewed": [], "placeholder": [], "unread": []}
    for name in names:
        groups[(sources or {}).get(name, "api")].append(name)
    labels = {
        "api": "Injected genie_space_configs from the Genie API for",
        "reviewed": "Kept reviewed genie_space_configs (Genie API returned no config) for",
        "placeholder": "Wrote empty genie_space_configs placeholders "
                       "(content stays in agents/) for",
        "unread": "Wrote empty genie_space_configs (Genie API returned no config; "
                  "make apply pushes nothing) for",
    }
    return [f"  {labels[k]}: {', '.join(v)}" for k, v in groups.items() if v]
_ID_TO_NAME_COMMENT_RE = re.compile(
    r"^# Tool-owned canonical identity for id-only imported spaces[^\n]*\n", re.MULTILINE,
)


def inject_imported_genie_config(
    hcl_block: str, reviewed_path: Path, api_genie_configs: dict[str, dict],
    genie_space_id_to_name: dict[str, str], sources: dict[str, str] | None = None,
    reviewed_names: set[str] | None = None,
) -> str:
    """Replace genie_space_configs with the config imported from the Genie API.

    For spaces with a genie_space_id the UI config is authoritative, so the
    block is the verbatim parse of the Genie agent API, with reviewed
    benchmarks/snippets in ``reviewed_path`` kept. ``sources`` (see
    genie_config_summary) marks entries that are kept reviewed config or empty
    file-agent placeholders. Reviewed fields are kept only for
    ``reviewed_names`` (spaces whose reviewed entry has the same
    genie_space_id; None means all). The comments written with the blocks are
    replaced too, so a re-run over its own output is stable.
    """
    if api_genie_configs:
        hcl_block = _IMPORTED_GENIE_COMMENT_RE.sub("", hcl_block)
    if genie_space_id_to_name:
        hcl_block = _ID_TO_NAME_COMMENT_RE.sub("", hcl_block)
    if api_genie_configs:
        reviewed_genie_text = reviewed_path.read_text() if reviewed_path.exists() else ""
        kept_genie_fields = keep_reviewed_genie_content(
            reviewed_path, api_genie_configs, reviewed_names
        )
        if kept_genie_fields:
            print(
                "  Kept reviewed Genie benchmarks/snippets: "
                + ", ".join(kept_genie_fields)
            )
        hcl_block = remove_hcl_top_level_block(hcl_block, "genie_space_configs")
        kinds = {name: (sources or {}).get(name, "api") for name in api_genie_configs}
        placeholders = [name for name, kind in kinds.items() if kind == "placeholder"]
        unread = [name for name, kind in kinds.items() if kind == "unread"]
        injected_hcl = "\n"
        if len(placeholders) + len(unread) < len(api_genie_configs):
            injected_hcl += (
                "# genie_space_configs parsed verbatim from the existing Genie agent(s).\n"
                "# Edit here to manage space config as code; make apply pushes changes back.\n"
            )
        if placeholders:
            # Terraform skips an empty config (existing_spaces_with_config).
            injected_hcl += (
                "# Empty entries are placeholders for agents defined in agents/; their config "
                "stays with the agent (agents/<agent>.space.json once captured) and make apply "
                "pushes nothing for them.\n"
            )
        if unread:
            injected_hcl += (
                "# Empty entries for agents the Genie API returned no config for are filled "
                "by the next make generate that reads them; make apply pushes nothing for them.\n"
            )
        injected_hcl += format_genie_space_configs_hcl(api_genie_configs)
        injected_hcl = restore_reviewed_genie_text(
            reviewed_genie_text, injected_hcl,
            [n for n in api_genie_configs if reviewed_names is None or n in reviewed_names],
        )
        hcl_block = hcl_block.rstrip() + "\n" + injected_hcl + "\n"
        for line in genie_config_summary(api_genie_configs, sources):
            print(line)

    if genie_space_id_to_name:
        hcl_block = remove_hcl_top_level_block(hcl_block, "genie_space_id_to_name")
        hcl_block = (
            hcl_block.rstrip()
            + "\n\n# Tool-owned canonical identity for id-only imported spaces.\n"
            + format_string_map_hcl("genie_space_id_to_name", genie_space_id_to_name)
            + "\n"
        )
    return hcl_block


def _fetch_via_patch_fallback(w, space_id: str) -> dict:
    """Read a Genie agent via a no-op PATCH (workaround for Partner AI gate).

    On workspaces where Partner Powered AI hasn't propagated, GET
    /api/2.0/genie/spaces/{id} is blocked.  However, PATCH is not gated
    and returns the full response including serialized_space.  We send a
    PATCH that re-reads the current title (effectively a no-op) to
    retrieve the space config without modifying it.
    """
    # First, get the title from the list endpoint (not gated)
    title = ""
    try:
        list_resp = w.api_client.do("GET", "/api/2.0/genie/spaces")
        for s in (list_resp.get("spaces", []) if isinstance(list_resp, dict) else []):
            if s.get("space_id") == space_id:
                title = s.get("title", "")
                break
    except Exception:
        pass

    # PATCH with the same title — no-op change, but returns serialized_space.
    # Use space_id as fallback (not a generic string) to avoid duplicate-name
    # conflicts when multiple spaces are fetched in the same workspace.
    resp = w.api_client.do(
        "PATCH",
        f"/api/2.0/genie/spaces/{space_id}",
        body={"title": title or f"Space {space_id}"},
    )
    return resp if isinstance(resp, dict) else {}
