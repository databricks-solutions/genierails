#!/usr/bin/env python3
"""
Generate ABAC masking_functions.sql and abac.auto.tfvars from table DDL files.

Reads DDL files from a folder (or fetches them live from Databricks),
combines them with the ABAC prompt template, sends to an LLM, and writes
the generated output files.  Optionally runs validate_abac.py on the result.

Authentication:
  The script reads auth.auto.tfvars for Databricks credentials and
  env.auto.tfvars for uc_catalog + uc_tables and environment config.  Catalog/schema
  for UDF deployment are auto-derived from uc_catalog (or the first table in uc_tables)
  (override with --catalog / --schema).

Supported LLM providers:
  - databricks (default) — Claude Sonnet via Databricks Foundation Model API
  - anthropic            — Claude via the Anthropic API
  - openai               — GPT-4o / o1 via OpenAI API

Usage:
  # One-time setup
  cp auth.auto.tfvars.example auth.auto.tfvars   # credentials (gitignored)
  cp env.auto.tfvars.example env.auto.tfvars     # tables + environment (checked in)
  # Edit env.auto.tfvars:
  #   uc_catalog = "prod_catalog"
  #   uc_tables  = ["sales.customers", "sales.orders", "finance.*"]

  # Generate (reads uc_catalog + uc_tables from env config; catalog/schema auto-derived)
  python generate_abac.py

  # Or override tables via CLI
  python generate_abac.py --tables prod.sales.customers prod.sales.orders

  # Use a specific provider / model
  python generate_abac.py --provider anthropic --model <anthropic-model-name>

  # Fall back to local DDL files (legacy — requires --catalog / --schema)
  cp my_tables.sql ddl/
  python generate_abac.py --catalog my_catalog --schema my_schema
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from pathlib import Path

from model_defaults import DEFAULT_MODELS, MODEL_ENV_VARS
from tag_vocabulary import REGISTRY
from access_tier_groups import (
    SETTING as ACCESS_TIER_GROUPS_SETTING,
    display_path as _env_display_path,
    parse_groups_arg,
    persist_access_tier_groups,
    persisted_access_tier_groups,
    render as render_access_tier_groups,
)
from genie_space_placeholder import agent_files_placeholder_error, placeholder_error
from walkthrough_marker import follows_walkthrough
from sensitivity_source import (
    ClassificationSource,
    Finding,
    LLMSource,
    LLM as _SRC_LLM,
    SensitivitySource,
    select_findings,
)
from treatment_derivation import (
    ACL_NEUTRAL_FALLBACK_COMMENT,
    DERIVED_TREATMENT_MASK_COMMENT_PREFIX,
    derive_treatment_model,
    load_treatment_config,
)
# Text/HCL helpers moved to hcl_text.py (18.7); re-exported for importers.
from hcl_text import (
    _hcl_str,
    format_genie_space_configs_hcl,
    _REVIEWED_GENIE_FIELDS,
    _hcl_value_end,
    _space_field_span,
    restore_reviewed_genie_text,
    format_string_map_hcl,
    remove_hcl_top_level_block,
    remove_hcl_top_level_list,
    strip_multi_space_legacy_genie_keys,
    strip_draft_genie_acl_fields,
    strip_abac_for_genie_mode,
    TFVARS_STRIP_KEYS,
    sanitize_tfvars_hcl,
    _trim_incomplete_genie_tail,
    _cleanup_stray_commas,
    fix_hcl_syntax,
    _find_bracket_section,
    _find_brace_blocks,
    _replace_bracket_section,
    _render_tag_policy_block,
    _render_tag_assignment_block,
    _render_treatment_override_block,
    _render_fgac_policy_block,
)
# Code split out of generate_abac.py (18.7) by area; re-exported for importers.
from abac_constants import (
    PRODUCT_NAME,
    PRODUCT_VERSION,
    SCRIPT_DIR,
    PROMPT_TEMPLATE_PATH,
)
from abac_overlays import (
    COUNTRIES_DIR,
    INDUSTRIES_DIR,
    load_country_overlays,
    load_industry_overlays,
    build_industry_detection_guidance,
)
from abac_tfvars import (
    _load_tfvars,
    persist_discovered_uc_tables,
    preserve_discovered_tables_for_incomplete_run,
    _validated_discovered_uc_tables,
    _validated_discovered_table_agents,
)
from abac_ddl import (
    load_ddl_files,
    _parse_table_ref,
    format_table_info,
    _normalize_footprint_table,
    footprint_table_refs,
    footprint_contains_column,
    scope_ddl_to_footprint,
    _organize_ddl_by_catalog,
)
from abac_genie_import import (
    _parse_str_field,
    parse_genie_config_from_serialized_space,
    keep_reviewed_genie_content,
    keep_reviewed_genie_content_from_config,
    _IMPORTED_GENIE_COMMENT_RE,
    genie_config_summary,
    _ID_TO_NAME_COMMENT_RE,
    inject_imported_genie_config,
    _fetch_via_patch_fallback,
)
from abac_llm import (
    extract_code_blocks,
    resolve_model,
    Spinner,
)
from abac_delta import (
    validate_delta_assignments,
    merge_delta_assignments,
    remove_stale_assignments,
)
from abac_autofix_tags import (
    _canonical_tag_key,
    _tag_key_family,
    _canonical_tag_value,
    _normalize_has_tag_refs,
    autofix_undefined_tag_refs,
    autofix_invalid_tag_values,
    _infer_column_categories,
    autofix_ambiguous_tag_values,
    autofix_canonical_tag_vocabulary,
    _PII_COLUMN_TAG_MAP,
    _PII_EXACT_COLUMN_TAG_MAP,
    _FINANCIAL_COLUMN_TAG_MAP,
    _PII_TAG_REQUIRED_FUNCTIONS,
    autofix_remove_uncovered_tags,
)
from abac_autofix_sql import (
    _parse_sql_function_names,
    _parse_sql_functions_by_schema,
    autofix_unsafe_row_filters,
    autofix_remove_bodyless_functions,
    autofix_inject_overlay_functions,
    autofix_cross_catalog_function_deployment,
)
from abac_autofix_policies import (
    autofix_missing_fgac_policies,
    _GENERIC_FUNCTION_PREFS,
    _GENERIC_SAFE_FUNCTIONS,
    _FUNCTION_EXPECTED_CATEGORIES,
    _infer_column_categories_full,
    _identifier_indicates_numeric_amount,
    _condition_numeric_tag_values,
    autofix_canonical_function_names,
    autofix_row_filter_column_refs,
    _remove_policy_block_by_name,
    autofix_duplicate_column_masks,
    autofix_forbidden_conditions,
    autofix_invalid_condition_values,
    autofix_malformed_conditions,
)
from abac_autofix_genie import (
    autofix_genie_config_fields,
    autofix_acl_groups,
    reject_unowned_draft_acls,
    autofix_missing_genie_space_entries,
)
from abac_deterministic import (
    write_deterministic_model,
    DETERMINISTIC_DRAFT_HEADER,
    deterministic_model_for,
)
from abac_groups import (
    GroupPreflightError,
    find_missing_idp_groups,
)
from abac_spaces import (
    sanitize_space_key,
    _BOOTSTRAP_MARKER,
    SpaceFolderError,
    SpaceFolder,
    _is_bootstrap_stub,
    _bootstrap_stub_owner,
    _has_real_content,
    _remove_bootstrap_stub,
    _describe,
    canonical_space_name,
    load_genie_space_id_to_name,
)
from abac_next_steps import (
    champion_genie_next_steps,
    native_classification_stop,
    _commit_offered,
    generate_next_steps,
)

WORK_DIR = Path.cwd()
DEFAULT_AUTH_FILE = WORK_DIR / "auth.auto.tfvars"
DEFAULT_ENV_FILE = WORK_DIR / "env.auto.tfvars"

# Pip name -> import name. The versions are pinned in shared/requirements.txt;
# nothing here installs them.
REQUIRED_PACKAGES = {
    "python-hcl2": "hcl2",
    "databricks-sdk": "databricks.sdk",
    "pyyaml": "yaml",
}


def _ensure_packages():
    """Refuse to run, naming the requirements file, if a required package is missing."""
    from scripts.dependencies import require
    from scripts.hcl2_guard import assert_supported_hcl2

    require(REQUIRED_PACKAGES)
    require({"databricks-sdk (the installed one predates databricks.sdk.useragent)": "databricks.sdk.useragent"})
    assert_supported_hcl2()


def _refuse_promoted_env(auth_file) -> None:
    """make generate's refusal (release_gate.generate_guard), for generate_abac.py run directly:
    a deterministic promoted env's generated/ comes only from promote-to."""
    from scripts.release_gate import Refused, generate_guard

    env_dir = Path(auth_file).resolve().parent
    try:
        generate_guard(env_dir, env_dir.name)
    except Refused as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    # Before the package check below, so a promoted env is refused as such even when
    # a package is missing; the package check then names anything still missing.
    _pre_args = argparse.ArgumentParser(add_help=False)
    _pre_args.add_argument("--auth-file", default=str(DEFAULT_AUTH_FILE))
    _refuse_promoted_env(_pre_args.parse_known_args()[0].auth_file)

_ensure_packages()


def load_auth_config(
    auth_file: Path, env_file: Path | None = None, *, strict_env: bool = False,
    allow_access_tier_placeholders: bool = False,
) -> dict:
    """Load config from auth + env tfvars files. Merges both; env overrides auth.

    Supports the new split format (uc_catalog + schema-relative uc_tables) as well as
    the legacy full-ref format (uc_tables = ["catalog.schema.table"]).  When uc_catalog
    is set, relative uc_tables entries are expanded into full 3-part refs before being
    returned so the rest of the script does not need to know about the split.
    """
    if env_file is None:
        env_file = auth_file.parent / "env.auto.tfvars"
    env_cfg = _load_tfvars(env_file, "environment", strict=strict_env)
    # Agent settings live in agents/<agent>.auto.tfvars (design 18.1); every
    # reader sees the same genie_spaces as Terraform does.
    from agent_files import AgentFileError, with_agents
    try:
        env_cfg = with_agents(env_file, env_cfg)
    except AgentFileError as exc:
        raise ValueError(str(exc)) from exc
    placeholder = agent_files_placeholder_error(env_file.parent) or placeholder_error(
        env_cfg, env_file, allow_access_tier_placeholders=allow_access_tier_placeholders
    )
    if placeholder:
        raise ValueError(placeholder)
    # Only read credentials after the committed config has passed the
    # placeholder preflight; no credential or account API should be touched
    # for an unfilled template.
    cfg = _load_tfvars(auth_file, "credentials")
    cfg.update(env_cfg)

    # Combine uc_catalog + relative uc_tables into full 3-part refs when the new
    # split format is used.  The --tables CLI flag always passes full refs directly
    # and bypasses this function, so only config-file values need expansion here.
    uc_catalog = cfg.get("uc_catalog", "")
    uc_tables = cfg.get("uc_tables", [])
    if uc_catalog and uc_tables:
        cfg["uc_tables"] = [f"{uc_catalog}.{t}" for t in uc_tables]

    if "uc_tables" in cfg and cfg["uc_tables"]:
        print(f"    uc_tables: {', '.join(cfg['uc_tables'])}")
    return cfg


_ACTIVE_DATABRICKS_AUTH: dict = {}


def configure_databricks_env(auth_cfg: dict):
    """Select explicit env-file auth for later model calls.

    Kept under its historical name for callers, but deliberately does not
    mutate ``DATABRICKS_*``.  Mutating only non-empty values left ambient shell
    variables and CLI profiles eligible to authenticate the SDK.
    """
    global _ACTIVE_DATABRICKS_AUTH
    _ACTIVE_DATABRICKS_AUTH = dict(auth_cfg)


def databricks_config(auth_cfg: dict | None = None, **kwargs):
    """Build an SDK Config pinned to auth.auto.tfvars, never ambient auth."""
    from scripts.auth_configured import oauth_config

    auth = auth_cfg if auth_cfg is not None else _ACTIVE_DATABRICKS_AUTH
    return oauth_config(
        auth,
        product=PRODUCT_NAME,
        product_version=PRODUCT_VERSION,
        **kwargs,
    )


def discover_agent_footprint(
    serialized_space: str | dict | None = None,
    declared_footprint: list | None = None,
    corroborated_footprint: list | None = None,
) -> list[dict]:
    """Enumerate the deterministic table/column footprint reachable by a Genie agent.

    Sources are additive: explicitly declared entries support greenfield spaces,
    while an existing space contributes its data sources and table/column
    references found in SQL definitions (benchmarks, snippets and joins).  A
    caller may pass workspace-corroborated entries (for example, successfully
    readable UC table metadata) without coupling this pure merge routine to the
    Databricks SDK.

    Entries may be strings (``catalog.schema.table`` or a fully-qualified
    column) or mappings with ``table``/``identifier`` and optional ``columns``.
    The result is sorted and de-duplicated.  An empty columns list means the
    whole table is reachable; otherwise columns are sorted and de-duplicated.
    """
    import json as _json

    tables: dict[str, set[str]] = {}
    table_display: dict[str, str] = {}
    whole_table: set[str] = set()

    def add(value, columns=None):
        if isinstance(value, dict):
            columns = value.get("columns", columns)
            value = value.get("table") or value.get("identifier") or value.get("name") or ""
        raw = str(value or "").strip().strip("`\"")
        parts = [p.strip("`\"") for p in raw.split(".")]
        table = _normalize_footprint_table(".".join(parts[:3])) if len(parts) >= 3 else ""
        if not table:
            return
        table_key = table.lower()
        tables.setdefault(table_key, set())
        table_display.setdefault(table_key, table)
        implied = parts[3] if len(parts) == 4 else ""
        col_values = columns if isinstance(columns, (list, tuple, set)) else ([columns] if columns else [])
        normalized_columns = {
            str(c).split(".")[-1].strip().strip("`\"") for c in col_values if str(c).strip()
        }
        if implied:
            normalized_columns.add(implied)
        if normalized_columns:
            tables[table_key].update(normalized_columns)
        else:
            # A whole-table declaration supersedes any named columns for it.
            whole_table.add(table_key)

    for entry in declared_footprint or []:
        add(entry)
    for entry in corroborated_footprint or []:
        add(entry)

    if isinstance(serialized_space, str):
        try:
            space = _json.loads(serialized_space)
        except Exception:
            space = {}
    else:
        space = serialized_space or {}

    for entry in space.get("data_sources", {}).get("tables", []) or []:
        add(entry)

    # Genie definitions contain executable SQL outside data_sources.  Capture
    # qualified table and column references so they cannot silently escape the
    # declared scan/grant boundary.
    sql_fragments: list[str] = []
    snippets = space.get("instructions", {}).get("sql_snippets", {}) or {}
    for kind in ("filters", "expressions", "measures"):
        for item in snippets.get(kind, []) or []:
            sql_fragments.append(_parse_str_field(item.get("sql", "")))
    for join in space.get("instructions", {}).get("join_specs", []) or []:
        add(join.get("left", {}).get("identifier", ""))
        add(join.get("right", {}).get("identifier", ""))
        sql_fragments.append(_parse_str_field(join.get("sql", "")))
    for benchmark in space.get("benchmarks", {}).get("questions", []) or []:
        for answer in benchmark.get("answer", []) or []:
            if str(answer.get("format", "")).upper() == "SQL":
                sql_fragments.append(_parse_str_field(answer.get("content", "")))

    qualified = re.compile(r"(?<![\w.])`?([A-Za-z_]\w*)`?\s*\.\s*`?([A-Za-z_]\w*)`?\s*\.\s*`?([A-Za-z_]\w*)`?(?:\s*\.\s*`?([A-Za-z_]\w*)`?)?")
    for sql in sql_fragments:
        for catalog, schema, table, column in qualified.findall(sql or ""):
            add(f"{catalog}.{schema}.{table}" + (f".{column}" if column else ""))

    return [
        {
            "table": table_display[table_key],
            "columns": [] if table_key in whole_table else sorted(tables[table_key], key=str.lower),
        }
        for table_key in sorted(tables)
    ]


def fetch_tables_from_genie_space(
    space_id: str,
    auth_cfg: dict,
    quick_check_only: bool = False,
) -> tuple[list[str], dict, str, bool]:
    """Fetch tables and config from an existing Genie agent via the REST API.

    Returns (table_identifiers, genie_config_dict, space_title, complete).
    Uses GET /api/2.0/genie/spaces/{space_id} and parses serialized_space.

    Falls back to PATCH when GET is blocked by Partner Powered AI / cross-geo
    restrictions (common on new AWS workspaces where the setting hasn't
    propagated).  PATCH is not gated and returns the full serialized_space.

    Retries up to 5 times with backoff when serialized_space is empty —
    Databricks may process it asynchronously immediately after creation.
    """
    import json as _json
    import time as _time

    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(config=databricks_config(auth_cfg))

    print(f"  Querying Genie agent {space_id}...")
    _used_patch_fallback = False
    try:
        resp = w.api_client.do(
            "GET",
            f"/api/2.0/genie/spaces/{space_id}",
            query={"include_serialized_space": "true"},
        )
    except Exception as e:
        err_msg = str(e)
        if "Partner Powered AI" in err_msg or "cross-Geo" in err_msg:
            # GET is gated behind Partner Powered AI on new workspaces.
            # PATCH is not gated and returns serialized_space in its response.
            print(f"  GET blocked by Partner Powered AI — falling back to PATCH...")
            try:
                resp = _fetch_via_patch_fallback(w, space_id)
            except Exception:
                print(
                    f"  WARNING: Could not reach Genie agent {space_id} via "
                    "PATCH fallback."
                )
                return [], {}, "", False
            _used_patch_fallback = True
        else:
            print(f"  WARNING: Could not reach Genie agent {space_id}.")
            return [], {}, "", False

    if not isinstance(resp, dict):
        print(f"  WARNING: Unexpected response type from Genie agent {space_id}.")
        return [], {}, "", False

    space_title = resp.get("title", "")
    description = resp.get("description", "")
    serialized = resp.get("serialized_space", "")

    # Genie agents may take 1-3 minutes after creation before serialized_space
    # is populated by the Databricks backend (async processing).
    # Skip retries when uc_tables is already provided (quick_check_only=True) —
    # in that case we only need the space config, not table discovery, and
    # it still reports incomplete so persisted governance is preserved.
    if not serialized and not quick_check_only:
        retry_delays = [5, 10, 20, 30, 45, 60, 90]
        for attempt, delay in enumerate(retry_delays, start=1):
            print(f"  Genie agent {space_id} has no serialized_space yet — "
                  f"retrying in {delay}s (attempt {attempt}/{len(retry_delays)})...")
            _time.sleep(delay)
            try:
                if _used_patch_fallback:
                    resp = _fetch_via_patch_fallback(w, space_id)
                else:
                    resp = w.api_client.do(
                        "GET",
                        f"/api/2.0/genie/spaces/{space_id}",
                        query={"include_serialized_space": "true"},
                    )
                space_title = resp.get("title", space_title)
                description = resp.get("description", description)
                serialized = resp.get("serialized_space", "")
            except Exception as e:
                print(f"  WARNING: Retry failed: {e}")
            if serialized:
                break

    if not serialized:
        print(f"  WARNING: Genie agent {space_id} returned no serialized_space after retries.")
        return [], {}, space_title, False

    # --- Tables ---
    try:
        space_data = _json.loads(serialized)
        identifiers = footprint_table_refs(discover_agent_footprint(space_data))
    except Exception as e:
        print(f"  WARNING: Could not parse table list from Genie agent {space_id}: {e}")
        return [], {}, space_title, False

    if identifiers:
        print(f"    Discovered {len(identifiers)} table(s): {', '.join(identifiers)}")
    else:
        print(f"  WARNING: Genie agent {space_id} has no tables configured yet.")

    # --- Config ---
    try:
        genie_config = parse_genie_config_from_serialized_space(
            serialized, description=description
        )
    except Exception as e:
        print(f"  WARNING: Could not parse config from Genie agent {space_id}: {e}")
        return [], {}, space_title, False
    n_benchmarks = len(genie_config.get("benchmarks", []))
    n_filters = len(genie_config.get("sql_filters", []))
    n_measures = len(genie_config.get("sql_measures", []))
    print(
        f"    Parsed config: {n_benchmarks} benchmark(s), "
        f"{n_filters} filter(s), {n_measures} measure(s)"
    )

    return identifiers, genie_config, space_title, True


def fetch_tables_from_databricks(
    table_refs: list[str],
    auth_cfg: dict,
) -> tuple[str, list[tuple[str, str]]]:
    """Fetch table DDLs from Databricks using the SDK.

    Returns (ddl_text, catalog_schema_pairs) where catalog_schema_pairs
    is a deduplicated list of (catalog, schema) tuples found.
    """
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(config=databricks_config(auth_cfg))

    tables = []
    for ref in table_refs:
        catalog, schema, table = _parse_table_ref(ref)
        if table == "*":
            print(f"  Listing tables in {catalog}.{schema}...")
            for t in w.tables.list(
                catalog_name=catalog, schema_name=schema
            ):
                tables.append(t)
                print(f"    Found: {t.full_name}")
        else:
            full_name = f"{catalog}.{schema}.{table}"
            print(f"  Fetching: {full_name}...")
            t = w.tables.get(full_name=full_name)
            tables.append(t)

    if not tables:
        print("ERROR: No tables found for the given references.")
        sys.exit(1)

    seen_pairs: dict[tuple[str, str], list[str]] = {}
    parts = []
    for t in tables:
        parts.append(format_table_info(t))
        cat = t.catalog_name
        sch = t.schema_name
        pair = (cat, sch)
        seen_pairs.setdefault(pair, []).append(t.name)

    ddl_text = "\n\n".join(parts)
    catalog_schemas = list(seen_pairs.keys())

    print(
        f"  Fetched {len(tables)} table(s) from "
        f"{len(catalog_schemas)} catalog.schema pair(s)\n"
    )
    return ddl_text, catalog_schemas


def build_prompt(ddl_text: str,
                 catalog_schemas: list[tuple[str, str]] | None = None,
                 group_names: list[str] | None = None,
                 per_space_name: str | None = None,
                 space_names: list[str] | None = None,
                 mode: str = "full",
                 countries: list[str] | None = None,
                 industries: list[str] | None = None,
                 create_groups: bool = False) -> str:
    """Build the full prompt by injecting DDL and optional group names into the template.

    create_groups controls group ownership in the generated config:
      * False (DEFAULT, consume) — the LLM must reuse the supplied ``group_names``
        exactly and must NOT invent, propose, or rename groups. The template's
        group-invention instructions are stripped so the LLM cannot mint groups
        that the consume-by-default account layer would then fail to look up.
      * True (opt-in, demo/greenfield) — the LLM proposes its own access-tier
        groups and the account layer creates them.

    When countries is set, country-specific identifier overlays are loaded from
    shared/countries/ and injected into the prompt to teach the LLM about
    region-specific masking patterns and regulatory context.

    When industries is set, industry-specific overlays are loaded from
    shared/industries/ and injected into the prompt with masking patterns,
    group templates, and access patterns for the target industry.

    When per_space_name is set, an extra instruction is injected telling the LLM
    to generate ONLY config for that specific space (skip groups and tag_policies,
    which are shared state established by full generation).

    When space_names is set, the LLM is told to use exactly those names as the
    keys in genie_space_configs — preventing it from inventing its own titles.
    """
    template = PROMPT_TEMPLATE_PATH.read_text()

    # Consume-by-default: unless create mode is explicitly requested, strip the
    # template's group-invention instructions so the LLM reuses the supplied
    # IdP-synced groups instead of minting new ones. Keeping numbering intact,
    # each invention line is rewritten (not deleted) into a consume instruction.
    if not create_groups:
        template = template.replace(
            '1. Create **groups** (access tiers like "Junior_Analyst", "Admin")',
            '1. Use the **groups** provided under "REQUIRED GROUP NAMES" — existing '
            'IdP-synced access tiers. Do NOT invent, rename, or add groups.',
        ).replace(
            "3. Propose groups — typically 2-5 access tiers "
            "(e.g., restricted, standard, privileged, admin)",
            '3. Use the group names provided under "REQUIRED GROUP NAMES" exactly — '
            "do NOT propose or invent new groups (they are owned by the IdP and "
            "consumed by name, not created here).",
        )

    section_marker = "### MY TABLES"
    idx = template.find(section_marker)

    cs_lines = ""
    if catalog_schemas:
        cs_lines = "Tables span these catalog.schema pairs:\n"
        for cat, sch in catalog_schemas:
            cs_lines += f"  - {cat}.{sch}\n"
        cs_lines += (
            "\nFor each fgac_policy, set catalog, function_catalog, and function_schema "
            "to match the catalog.schema of the tables the policy applies to.\n"
        )

    groups_lines = ""
    if group_names:
        groups_lines = (
            "\n### REQUIRED GROUP NAMES\n\n"
            "Use EXACTLY these group names in the generated config (groups, "
            "fgac_policies to_principals, genie ACLs). Do NOT invent new names.\n\n"
        )
        for g in group_names:
            groups_lines += f"  - {g}\n"
        groups_lines += "\n"

    space_names_lines = ""
    if space_names:
        space_names_lines = (
            "\n### REQUIRED GENIE AGENT NAMES\n\n"
            "Use EXACTLY these name(s) as the keys in `genie_space_configs`. "
            "Do NOT rename, merge, or invent alternative titles. "
            "Each name must appear verbatim as a map key.\n\n"
        )
        for name in space_names:
            space_names_lines += f"  - \"{name}\"\n"
        space_names_lines += "\n"

    per_space_instruction = ""
    if per_space_name:
        per_space_instruction = (
            "\n### PER-SPACE GENERATION MODE\n\n"
            f"You are generating config for a SINGLE Genie agent named: \"{per_space_name}\"\n\n"
            "IMPORTANT CONSTRAINTS:\n"
            "- Generate ONLY: genie_space_configs (for this space), tag_assignments "
            "(for the tables listed below), fgac_policies, masking functions, and "
            "tag_policies for any NEW tag keys required by this space's data domain.\n"
            "- If you use a tag_key in tag_assignments or fgac_policies conditions, "
            "you MUST define the corresponding tag_policy in this output.\n"
            "- Do NOT generate 'groups' — those are established shared governance state.\n"
            "- Do NOT generate 'group_members' — those are established shared governance state.\n"
            "- The groups to use in fgac_policies and genie ACLs are listed under "
            "REQUIRED GROUP NAMES above. Use them exactly.\n\n"
        )
    elif mode == "governance":
        per_space_instruction = (
            "\n### GOVERNANCE-ONLY MODE\n\n"
            "You are generating ABAC governance configuration for a central Data Governance team.\n\n"
            "IMPORTANT CONSTRAINTS:\n"
            "- Generate: groups, tag_policies, tag_assignments, fgac_policies, and masking functions.\n"
            "- Do NOT generate 'genie_space_configs' — Genie agent content is managed independently "
            "by each BU team. Omit the genie_space_configs block entirely from your output.\n"
            "- Focus on data classification (tags), access policies (FGAC), and masking functions "
            "that apply to the governed tables regardless of which Genie agents query them.\n\n"
        )
    elif mode == "genie":
        per_space_instruction = (
            "\n### GENIE-ONLY MODE\n\n"
            "You are generating Genie agent configurations for a BU team. "
            "The ABAC governance (groups, tag policies, tag assignments, FGAC policies, masking "
            "functions) is managed by a central Data Governance team — do NOT generate any of that.\n\n"
            "IMPORTANT CONSTRAINTS:\n"
            "- Generate ONLY: genie_space_configs (with instructions, sample_questions, benchmarks, "
            "sql_measures, sql_filters, sql_expressions, and join_specs for each Genie agent).\n"
            "- Do NOT generate 'groups' — use the group names listed under REQUIRED GROUP NAMES.\n"
            "- Do NOT generate 'tag_policies' — those are managed by the governance team.\n"
            "- Do NOT generate 'tag_assignments' — those are managed by the governance team.\n"
            "- Do NOT generate 'fgac_policies' — those are managed by the governance team.\n"
            "- Do NOT generate any masking SQL functions — those are managed by the governance team.\n"
            "- Do NOT include any placeholder comments, commented-out examples, or stub lines for "
            "the omitted sections (e.g. do NOT write '# tag_assignments = []' or similar).\n"
            "- Output only the HCL code block (genie_space_configs). "
            "The SQL code block should be empty or omitted.\n\n"
        )

    vocabulary_instruction = REGISTRY.render_prompt_block() + "\n"

    country_instruction = ""
    if countries:
        country_instruction = load_country_overlays(countries)

    industry_instruction = ""
    if industries:
        industry_instruction = load_industry_overlays(industries)
    overlay_detection_prompt = ""
    if industries:
        overlay_detection_prompt, _ = build_industry_detection_guidance(
            ddl_text,
            industries,
        )

    if idx == -1:
        print("WARNING: Could not find '### MY TABLES' in ABAC_PROMPT.md")
        print("  Appending DDL at the end of the prompt instead.\n")
        prompt = template + (
            f"\n\n{per_space_instruction}{vocabulary_instruction}"
            f"{country_instruction}{industry_instruction}{overlay_detection_prompt}"
            f"{groups_lines}{space_names_lines}{cs_lines}\n\n{ddl_text}\n"
        )
    else:
        prompt_body = template[:idx].rstrip()
        user_input = (
            f"\n\n{per_space_instruction}"
            f"{vocabulary_instruction}"
            f"{country_instruction}"
            f"{industry_instruction}"
            f"{overlay_detection_prompt}"
            f"{groups_lines}"
            f"{space_names_lines}"
            f"### MY TABLES\n\n"
            f"{cs_lines}\n"
            f"{_organize_ddl_by_catalog(ddl_text)}\n"
        )
        prompt = prompt_body + user_input

    return prompt


def call_anthropic(prompt: str, model: str) -> str:
    """Call Claude via the Anthropic API."""
    try:
        import anthropic
    except ImportError:
        print("ERROR: anthropic package not installed. Run:")
        print("  pip install anthropic")
        sys.exit(2)

    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        print("ERROR: ANTHROPIC_API_KEY environment variable not set.")
        print("  export ANTHROPIC_API_KEY='sk-ant-...'")
        sys.exit(1)

    client = anthropic.Anthropic(api_key=api_key)
    print(f"  Calling Anthropic ({model})...")

    message = client.messages.create(
        model=model,
        max_tokens=32768,
        temperature=0,
        messages=[{"role": "user", "content": prompt}],
    )
    return message.content[0].text


def call_openai(prompt: str, model: str) -> str:
    """Call GPT via the OpenAI API."""
    try:
        import openai
    except ImportError:
        print("ERROR: openai package not installed. Run:")
        print("  pip install openai")
        sys.exit(2)

    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        print("ERROR: OPENAI_API_KEY environment variable not set.")
        print("  export OPENAI_API_KEY='sk-...'")
        sys.exit(1)

    client = openai.OpenAI(api_key=api_key)
    print(f"  Calling OpenAI ({model})...")

    response = client.chat.completions.create(
        model=model,
        messages=[
            {"role": "system", "content": "You are a Databricks Unity Catalog ABAC expert."},
            {"role": "user", "content": prompt},
        ],
        max_tokens=32768,
        temperature=0,
    )
    return response.choices[0].message.content


def call_databricks(prompt: str, model: str) -> str:
    """Call a model via the Databricks Foundation Model API."""
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
    except ImportError:
        print("ERROR: databricks-sdk package not installed. Run:")
        print("  python3 -m pip install -r shared/requirements.txt")
        sys.exit(2)

    cfg = databricks_config(http_timeout_seconds=900)
    w = WorkspaceClient(config=cfg)
    print(f"  Calling Databricks FMAPI ({model})...")

    query_args = dict(
        name=model,
        messages=[
            ChatMessage(role=ChatMessageRole.SYSTEM, content="You are a Databricks Unity Catalog ABAC expert."),
            ChatMessage(role=ChatMessageRole.USER, content=prompt),
        ],
        max_tokens=32768,
    )
    # Claude 5+ endpoints reject the temperature parameter. Keep deterministic
    # temperature=0 behavior for older/current models that support it.
    if not re.match(r"^databricks-claude-(?:sonnet|opus)-(?:[5-9]|\d{2})", model):
        query_args["temperature"] = 0

    response = w.serving_endpoints.query(**query_args)
    content = response.choices[0].message.content
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        text_blocks = []
        for block in content:
            block_type = block.get("type") if isinstance(block, dict) else getattr(block, "type", "")
            block_text = block.get("text", "") if isinstance(block, dict) else getattr(block, "text", "")
            if block_type == "text" and block_text:
                text_blocks.append(block_text)
        if text_blocks:
            return "\n".join(text_blocks)
    raise ValueError(f"Databricks FMAPI model {model} returned no text content")


PROVIDERS = {
    "databricks": {
        "call": call_databricks,
    },
    "anthropic": {
        "call": call_anthropic,
    },
    "openai": {
        "call": call_openai,
    },
}


def add_model_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the provider and model arguments consumed by main()."""
    parser.add_argument(
        "--provider",
        choices=list(PROVIDERS.keys()),
        default="databricks",
        help="LLM provider (default: databricks)",
    )
    parser.add_argument(
        "--model",
        help="Model name (overrides the selected provider's environment variable)",
    )


def call_with_retries(call_fn, prompt: str, model: str, max_retries: int) -> str:
    """Call an LLM provider with exponential backoff retries."""
    last_error = None
    for attempt in range(1, max_retries + 1):
        try:
            with Spinner(f"Calling LLM (attempt {attempt}/{max_retries})"):
                return call_fn(prompt, model)
        except Exception as e:
            last_error = e
            if attempt < max_retries:
                wait = min(2 ** attempt, 60)
                print(f"\n  Attempt {attempt} failed: {e}")
                print(f"  Retrying in {wait}s...")
                time.sleep(wait)
            else:
                print(f"\n  Attempt {attempt} failed: {e}")
    raise RuntimeError(f"All {max_retries} attempts failed. Last error: {last_error}")


def _fetch_live_tag_policy_values(auth_cfg: dict | None = None) -> dict[str, set[str]]:
    """Query Databricks for existing tag policy keys and their allowed values.

    Returns {tag_key: set(values)}.  Returns an empty dict on any failure
    (network, auth, API unavailable) so callers can proceed without live data.
    """
    try:
        from databricks.sdk import WorkspaceClient
        if auth_cfg is None and not _ACTIVE_DATABRICKS_AUTH:
            return {}
        w = WorkspaceClient(config=databricks_config(auth_cfg))
        result: dict[str, set[str]] = {}
        for tp in w.tag_policies.list_tag_policies():
            tag_key = getattr(tp, "tag_key", "") or ""
            values = {
                getattr(v, "name", "") or ""
                for v in (getattr(tp, "values", None) or [])
                if getattr(v, "name", "") or ""
            }
            if tag_key:
                result[tag_key] = values
        return result
    except Exception as exc:
        print(f"  [AUTOFIX] Could not fetch live tag policies ({exc}); using file-only values")
        return {}


class NativeClassificationRequiredError(RuntimeError):
    """Raised when native classification is required but cannot be read."""


def _fetch_live_classification_source(
    table_refs: list[str] | None,
    auth_cfg: dict,
    *,
    require_native: bool = False,
) -> SensitivitySource | None:
    """Best-effort: build a ClassificationSource from native UC Data Classification.

    Queries ``system.information_schema.column_tags`` (``class.*`` namespace) —
    and ``system.data_classification.results`` when present — through a SQL
    warehouse, using the same statement-execution pattern as
    scripts/audit_schema_drift.py.

    Returns ``None`` for unavailable/empty native data only when native mode is
    not required.  With ``require_native=True`` every unreadable or empty scan
    is a hard failure, preventing a silent downgrade to LLM inference.
    """
    # Concrete tables and schema-scoped ``catalog.schema.*`` footprints are both
    # readable; dropping wildcards here silently skipped native classification.
    catalog = str(auth_cfg.get("uc_catalog") or "").strip().strip("`\"")
    table_fqns = []
    unresolved = []
    for ref in table_refs or []:
        normalized = ".".join(
            part.strip().strip("`\"") for part in str(ref).strip().split(".")
        )
        parts = normalized.split(".")
        if len(parts) == 2 and catalog:
            normalized = f"{catalog}.{normalized}"
            parts = normalized.split(".")
        if len(parts) == 3 and "*" not in parts[:2]:
            table_fqns.append(normalized)
        else:
            unresolved.append(str(ref))
    if unresolved and require_native:
        raise NativeClassificationRequiredError(
            "Required native classification footprint contains unresolvable "
            f"table references: {', '.join(unresolved)}"
        )
    if not table_fqns:
        if require_native:
            raise NativeClassificationRequiredError(
                "No resolvable catalog.schema.table footprint is available for "
                "required native classification"
            )
        return None
    try:
        from databricks.sdk import WorkspaceClient
        from scripts.audit_schema_drift import _run_sql

        w = WorkspaceClient(config=databricks_config(auth_cfg))

        warehouse_id = str(auth_cfg.get("sql_warehouse_id") or "").strip()
        if not warehouse_id:
            for wh in w.warehouses.list():
                if wh.id:
                    warehouse_id = wh.id
                    break
        if not warehouse_id:
            message = "No SQL warehouse available for native classification read"
            if require_native:
                raise NativeClassificationRequiredError(message)
            print(f"  [SENSITIVITY] {message}; using DDL inference only")
            return None

        source = ClassificationSource.from_run_sql(
            lambda sql: _run_sql(w, warehouse_id, sql), table_fqns,
            require_native=require_native,
        )
        if not source.has_native_data():
            message = (
                "Native classification read succeeded but returned 0 class.* "
                "findings for the declared footprint — in Catalog Explorer, open "
                "the catalog > Details tab > Data classification and turn it on. "
                "When the scan finishes, review the detections and exclude any false "
                "positives, then turn on auto-tagging and wait until the class.* tags appear"
            )
            if require_native:
                raise NativeClassificationRequiredError(message)
            print(f"  [SENSITIVITY] {message}; using DDL inference only")
            return None
        print(
            "  [SENSITIVITY] Native UC Data Classification found for "
            f"{len(source.classified_columns())} column(s) (class.* tags) — "
            "using as authoritative sensitivity source"
        )
        return source
    except Exception as exc:
        if require_native:
            if isinstance(exc, NativeClassificationRequiredError):
                raise
            raise NativeClassificationRequiredError(
                f"Could not read required native classification: {exc}"
            ) from exc
        print(f"  [SENSITIVITY] Could not read native classification ({exc}); using DDL inference only")
        return None


_LIVE_POLICIES_REPORTED = False


def autofix_tag_policies(tfvars_path: Path, auth_cfg: dict | None = None) -> int:
    """Add tag values used in assignments/policies but missing from tag_policies.

    When explicit environment credentials are supplied, also seeds allowed values
    from live tag policies so the generated config doesn't reference values that
    don't exist in the live policy.
    """
    text = tfvars_path.read_text()

    live_policies = _fetch_live_tag_policy_values(auth_cfg)
    global _LIVE_POLICIES_REPORTED
    if live_policies and (not _LIVE_POLICIES_REPORTED or os.environ.get("VERBOSE") == "1"):
        print(f"  [AUTOFIX] Loaded {len(live_policies)} live tag policy/ies from Databricks")
        _LIVE_POLICIES_REPORTED = True

    # Map key → (list_of_values, raw_values_text) preserving the EXACT text
    # from the file so that the replacement uses the original formatting.
    allowed: dict[str, list[str]] = {}
    raw_vals_text: dict[str, str] = {}  # key → exact captured text inside [...]
    for m in re.finditer(
        r'\{\s*key\s*=\s*"([^"]+)"[^}]*?values\s*=\s*\[([^\]]*)\]',
        text,
        re.DOTALL,
    ):
        key = m.group(1)
        raw = m.group(2)
        file_values = re.findall(r'"([^"]+)"', raw)
        live_values = live_policies.get(key, set())
        allowed[key] = list(dict.fromkeys(file_values + sorted(live_values - set(file_values))))
        raw_vals_text[key] = raw

    # Collect tag_key/tag_value pairs from tag_assignments using HCL parsing
    # (the regex approach with [^}]*? is fragile when blocks contain comments
    # with closing braces).
    used: dict[str, set[str]] = {}
    try:
        import hcl2 as _hcl2_tp
        import io as _io_tp
        cfg = _hcl2_tp.load(_io_tp.StringIO(text))
        for ta in cfg.get("tag_assignments", []):
            if isinstance(ta, dict):
                tk = ta.get("tag_key", "")
                tv = ta.get("tag_value", "")
                if tk and tv:
                    used.setdefault(tk, set()).add(tv)
    except Exception:
        # Fallback to regex if HCL parsing fails (e.g. syntax errors in draft)
        for m in re.finditer(
            r'tag_key\s*=\s*"([^"]+)"[^}]*?tag_value\s*=\s*"([^"]+)"',
            text, re.DOTALL,
        ):
            used.setdefault(m.group(1), set()).add(m.group(2))
        for m in re.finditer(
            r'tag_value\s*=\s*"([^"]+)"[^}]*?tag_key\s*=\s*"([^"]+)"',
            text, re.DOTALL,
        ):
            used.setdefault(m.group(2), set()).add(m.group(1))
    # NOTE: We intentionally do NOT add values from hasTagValue() in FGAC
    # conditions.  The LLM sometimes hallucinate tag values in conditions
    # (e.g. 'full_card' when the policy only defines 'masked_card_last4').
    # Adding these to the tag policy would promote hallucinations into valid
    # values.  Instead, autofix_invalid_condition_values() (below) removes
    # FGAC policies that reference values not in the tag policy.

    added_total = 0
    for key in used:
        if key not in allowed:
            continue
        missing = sorted(used[key] - set(allowed[key]))
        if not missing:
            continue
        # Use the RAW captured text as the search key (exact match) so
        # spacing/formatting differences in the original don't cause misses.
        # The replacement uses normalized ", " separators.
        raw_old = raw_vals_text[key]
        new_vals = ", ".join(f'"{v}"' for v in allowed[key] + missing)
        text = text.replace(
            f'values = [{raw_old}]',
            f'values = [{new_vals}]',
            1,
        )
        allowed[key].extend(missing)
        raw_vals_text[key] = new_vals
        added_total += len(missing)
        for val in missing:
            print(f"  [AUTOFIX] Added '{val}' to tag_policy '{key}'")

    if added_total:
        tfvars_path.write_text(text)

    return added_total


# Databricks platform limits for ABAC policies.
# Ref: https://docs.databricks.com/en/data-governance/unity-catalog/abac/policies#policy-quotas
#   Metastore: 10,000 | Catalog: 100 | Schema: 100 | Table: 50
#   Principals per policy: 20 (soft limits — contact Databricks to increase)
# The autofix enforces the per-catalog limit.  The per-table limit (50) is
# not enforced here because tag-based policies match columns indirectly;
# a single policy can cover multiple tables.  In practice, schemas rarely
# exceed 50 policies per table.
_FGAC_PER_CATALOG_LIMIT = 100  # max policies per catalog


def autofix_fgac_policy_count(tfvars_path: Path) -> int:
    """Fail when generated policies exceed Unity Catalog's catalog quota.

    Option-B treatment derivation normally emits only one mask per treatment
    and catalog, so quota pressure is substantially reduced.  It is never safe
    to resolve an excess by deleting policies (or the sensitive assignments
    they protect), however.
    """
    try:
        import hcl2  # type: ignore
    except ImportError:
        return 0

    text = tfvars_path.read_text()

    try:
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies", [])
    if not policies:
        return 0

    per_catalog_policies: dict[str, list[tuple[int, dict]]] = {}
    for idx, p in enumerate(policies):
        cat = p.get("catalog", "") or p.get("function_catalog", "")
        if cat:
            per_catalog_policies.setdefault(cat, []).append((idx, p))

    excess: list[str] = []
    for cat, indexed_policies in per_catalog_policies.items():
        if len(indexed_policies) > _FGAC_PER_CATALOG_LIMIT:
            names = [p.get("name", "<unnamed>") for _, p in indexed_policies]
            excess.append(
                f"catalog '{cat}' has {len(indexed_policies)} policies "
                f"(limit {_FGAC_PER_CATALOG_LIMIT}): {', '.join(names)}"
            )
    if excess:
        raise ValueError("FGAC policy quota exceeded; no policies were dropped. " + " | ".join(excess))
    return 0


def derive_enforcement_treatments(tfvars_path: Path) -> int:
    """Materialize one ``gr_treatment`` value and mask per sensitive column."""
    try:
        import hcl2
        text = tfvars_path.read_text()
        cfg = hcl2.loads(text)
    except Exception as exc:
        raise RuntimeError(
            f"Cannot derive enforcement treatments from {tfvars_path}: {exc}"
        ) from exc

    provenance = re.findall(
        r"^\s*#\s*gr\.classification_unmapped:[^\n]+$", text, re.MULTILINE
    )
    # Only an untransformed draft can contribute a source-less, model-authored
    # explicit treatment. Generated masks are durable provenance that this file
    # has already passed through derivation; without this guard, its own
    # gr_treatment output could become a sticky override on the next pass.
    already_derived = any(
        str(policy.get("name") or "").startswith("gr_mask_")
        and str(policy.get("match_alias") or "").startswith("gr_treatment_")
        and str(policy.get("comment") or "").startswith(
            DERIVED_TREATMENT_MASK_COMMENT_PREFIX
        )
        for policy in (cfg.get("fgac_policies") or [])
    )
    derived, changes = derive_treatment_model(
        cfg,
        load_treatment_config(),
        capture_source_less_explicit=not already_derived,
    )
    if not changes:
        return 0
    text = _replace_bracket_section(
        text, "tag_policies",
        [_render_tag_policy_block(item) for item in derived.get("tag_policies", [])],
    )
    text = _replace_bracket_section(
        text, "tag_assignments",
        [_render_tag_assignment_block(item) for item in derived.get("tag_assignments", [])],
    )
    overrides = derived.get("treatment_overrides") or []
    if overrides:
        rendered = [
            _render_treatment_override_block(item) for item in overrides
        ]
        if _find_bracket_section(text, "treatment_overrides") is None:
            block = "treatment_overrides = [\n" + ",\n".join(rendered) + "\n]\n\n"
            text = block + text
        else:
            text = _replace_bracket_section(text, "treatment_overrides", rendered)
    text = _replace_bracket_section(
        text, "fgac_policies",
        [_render_fgac_policy_block(item) for item in derived.get("fgac_policies", [])],
    )
    if provenance:
        text = "\n".join(provenance) + "\n" + text
    tfvars_path.write_text(text)
    return changes


def strip_native_source_assignments(tfvars_path: Path) -> int:
    """Keep only gr_treatment for native-classification enforcement.

    Native class.* tags already carry the authoritative sensitivity signal.
    Materializing intermediate pii_level/pci_level values is redundant and can
    conflict with centrally owned vocabularies; Option B needs only the single
    derived gr_treatment assignment.
    """
    import hcl2

    text = tfvars_path.read_text()
    cfg = hcl2.loads(text)
    treatment_cfg = load_treatment_config()
    mapped_sources = {
        source for treatment in treatment_cfg.treatments for source in treatment.sources
    }
    assignments = cfg.get("tag_assignments", []) or []
    sensitivity_keys = {key for key, _ in mapped_sources}
    retained = [
        assignment for assignment in assignments
        if not (
            assignment.get("entity_type") == "columns"
            and (assignment.get("tag_key"), assignment.get("tag_value")) in mapped_sources
        )
    ]
    removed = len(assignments) - len(retained)
    if removed:
        text = _replace_bracket_section(
            text,
            "tag_assignments",
            [_render_tag_assignment_block(item) for item in retained],
        )
        # Native class.* is the source vocabulary; do not emit centrally owned
        # sensitivity tag-policy definitions that this layer must not mutate.
        policies = [
            policy for policy in (cfg.get("tag_policies", []) or [])
            if policy.get("key") not in sensitivity_keys
        ]
        text = _replace_bracket_section(
            text,
            "tag_policies",
            [_render_tag_policy_block(item) for item in policies],
        )
        tfvars_path.write_text(text)
    return removed


def derive_and_finalize_treatments(
    tfvars_path: Path,
    *,
    native_authoritative: bool,
) -> tuple[int, int]:
    """Run the identical treatment finalization used by initial and retry paths."""
    derived = derive_enforcement_treatments(tfvars_path)
    stripped = strip_native_source_assignments(tfvars_path) if native_authoritative else 0
    return derived, stripped


def ensure_derived_treatment_functions(tfvars_path: Path, sql_path: Path | None) -> int:
    """Emit deterministic UDFs required by derived treatment policies.

    A derived ``gr_treatment`` policy is configuration-owned, so a missing or
    bodyless LLM function must not make the generic reference repair replace its
    configured function with ``mask_redact``.  Treatments with a deterministic
    definition in treatment_config.json are restored before reference repair.
    """
    if not sql_path or not sql_path.exists():
        return 0
    import hcl2

    cfg = hcl2.loads(tfvars_path.read_text())
    required_values = {
        value
        for policy in (cfg.get("fgac_policies", []) or [])
        for value in re.findall(
            r"hasTagValue\(\s*'gr_treatment'\s*,\s*'([^']+)'\s*\)",
            policy.get("match_condition", "") or "",
        )
    }
    existing = _parse_sql_function_names(sql_path)
    definitions = {
        treatment.value: treatment
        for treatment in load_treatment_config().treatments
        if treatment.udf_signature and treatment.udf_body
    }
    missing = [
        definitions[value] for value in sorted(required_values)
        if value in definitions and definitions[value].masking_function not in existing
    ]
    if not missing:
        return 0

    sql = sql_path.read_text().rstrip()
    blocks = ["\n\n-- === Treatment functions restored from treatment_config.json ==="]
    for treatment in missing:
        blocks.append(
            f"\nCREATE OR REPLACE FUNCTION {treatment.udf_signature}\n"
            f"RETURN {treatment.udf_body};"
        )
        print(
            f"  [AUTOFIX] Restored treatment function "
            f"'{treatment.masking_function}' from treatment_config.json"
        )
    sql_path.write_text(sql + "\n" + "\n".join(blocks) + "\n")
    return len(missing)


def write_deterministic_draft(
    out_dir: Path, auth_cfg: dict, *, mode: str, group_names: list[str],
    catalog_schemas: list[tuple[str, str]], api_genie_configs: dict[str, dict],
    genie_space_id_to_name: dict[str, str], bootstrap_spaces: bool,
    genie_config_sources: dict[str, str] | None = None,
    reviewed_genie_names: set[str] | None = None,
) -> tuple[Path, Path]:
    """Write a deterministic env's draft without a model (design decision 5).

    The reviewed draft in ``out_dir`` is the base, so reviewed group
    descriptions, row filters and non-column tags are kept. ``groups`` is the
    consumed tier list and genie_space_configs is the Genie API import; the
    column masks and treatment facts are then replaced by
    write_deterministic_model. Returns (abac.auto.tfvars, masking_functions.sql).
    """
    import hcl2
    from scripts.merge_space_configs import _render_value

    tfvars_path = out_dir / "abac.auto.tfvars"
    sql_path = out_dir / "masking_functions.sql"
    reviewed = tfvars_path.read_text() if tfvars_path.exists() else ""
    text = reviewed or DETERMINISTIC_DRAFT_HEADER
    reviewed_cfg = hcl2.loads(reviewed) if reviewed else {}
    kept_genie_fields = []
    if api_genie_configs:
        kept_genie_fields = keep_reviewed_genie_content_from_config(
            reviewed_cfg, api_genie_configs, reviewed_genie_names
        )
    desired_mapping = {} if mode == "governance" else genie_space_id_to_name
    config_changed = (
        mode == "governance"
        or (
            bool(api_genie_configs)
            and (reviewed_cfg.get("genie_space_configs") or {}) != api_genie_configs
        )
    )
    if mode == "genie":
        text = strip_abac_for_genie_mode(text)
    # Replaced tool-owned blocks are appended in a fixed order. An unchanged
    # groups block stays in place so preserved blocks cannot reorder it.
    mapping_changed = (reviewed_cfg.get("genie_space_id_to_name") or {}) != desired_mapping
    owned = ["genie_space_id_to_name"] if mapping_changed else []
    if config_changed:
        owned.append("genie_space_configs")
    for key in owned:
        text = remove_hcl_top_level_block(text, key)
    if config_changed:
        text = _IMPORTED_GENIE_COMMENT_RE.sub("", text)
    if mapping_changed:
        text = _ID_TO_NAME_COMMENT_RE.sub("", text)
    text = text.rstrip() + "\n"
    if mode != "genie":
        reviewed_groups = reviewed_cfg.get("groups") or {}
        groups = {
            name: {"description": str((reviewed_groups.get(name) or {}).get("description") or "")}
            for name in group_names
        }
        # Keep an unchanged block where it is. Moving it after a preserved
        # Genie block makes a no-input-change rerun differ from the first run.
        if reviewed_groups != groups:
            text = remove_hcl_top_level_block(text, "groups")
            text = text.rstrip() + "\n\ngroups = " + _render_value(groups) + "\n"
    if mode != "governance":
        text = inject_imported_genie_config(
            text, tfvars_path, api_genie_configs if config_changed else {},
            desired_mapping if mapping_changed else {}, genie_config_sources,
            reviewed_genie_names,
        )
        if api_genie_configs and not config_changed:
            if reviewed_cfg:
                print(f"  Loaded reviewed Genie config from: {tfvars_path}")
            if kept_genie_fields:
                print(
                    "  Kept reviewed Genie benchmarks/snippets: "
                    + ", ".join(kept_genie_fields)
                )
            for line in genie_config_summary(api_genie_configs, genie_config_sources):
                print(line)
    tfvars_path.write_text(text.rstrip() + "\n")

    if mode != "governance":
        strip_draft_genie_acl_fields(tfvars_path)
        autofix_genie_config_fields(tfvars_path)
        autofix_missing_genie_space_entries(tfvars_path, auth_cfg)
        if bootstrap_spaces:
            env_tfvars = tfvars_path.parent.parent / "env.auto.tfvars"
            try:
                n_acl = autofix_acl_groups(
                    tfvars_path,
                    env_tfvars if env_tfvars.exists() else None,
                    defer_unmapped=mode == "genie",
                )
            except ValueError as exc:
                # Decision 4: an agent without acl_groups stops the run.
                if reviewed:
                    tfvars_path.write_text(reviewed)
                else:
                    tfvars_path.unlink()
                print(f"ERROR: {exc}")
                sys.exit(1)
            if n_acl:
                print(f"  Derived ACL sidecar for {n_acl} Genie agent(s)")

    # Reviewed functions stay (row filters use them; legacy masks are never
    # dropped); write_deterministic_model replaces only the library block.
    if mode != "genie" and not sql_path.exists():
        sql = "-- GENERATED MASKING FUNCTIONS (deterministic governance)\n"
        if catalog_schemas:
            sql += f"USE CATALOG {catalog_schemas[0][0]};\nUSE SCHEMA {catalog_schemas[0][1]};\n"
        sql_path.write_text(sql)
    print(f"  abac.auto.tfvars written to: {tfvars_path} (deterministic; no model called)")

    if bootstrap_spaces:
        bootstrap_per_space_dirs(out_dir, auth_cfg, tfvars_path.read_text())
    return tfvars_path, sql_path


# fgac_policies whose function an autofix changed or removed during this run.
# A reviewed rule can then restore the policy, so policy_autofix_results
# reports what each one finally became.
_POLICY_AUTOFIXES: set[str] = set()


def policy_autofix_results(tfvars_path: Path, reviewed_cfg: dict) -> list[str]:
    """One line per autofixed policy: what generated/abac.auto.tfvars holds now."""
    if not _POLICY_AUTOFIXES:
        return []
    try:
        import hcl2
        final = {p.get("name", ""): p for p in hcl2.loads(tfvars_path.read_text()).get("fgac_policies") or []}
    except Exception:
        return []
    reviewed = {p.get("name", ""): p for p in reviewed_cfg.get("fgac_policies") or []}
    lines = []
    for name in sorted(_POLICY_AUTOFIXES):
        policy = final.get(name)
        if policy is None:
            lines.append(f"  result: policy '{name}' is not in {tfvars_path.name} (removed by the autofix above)")
            continue
        function = ".".join(
            part for part in (policy.get("function_catalog"), policy.get("function_schema"),
                              policy.get("function_name")) if part
        )
        how = ("reviewed rule kept; the autofix above was discarded"
               if json.dumps(reviewed.get(name), sort_keys=True) == json.dumps(policy, sort_keys=True)
               else "the autofix above applies")
        lines.append(f"  result: policy '{name}' uses {function} in {tfvars_path.name} ({how})")
    return lines


def autofix_invalid_function_refs(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Fix FGAC policies referencing functions that don't exist in the SQL file.

    Search order for a replacement when the declared (cat, sch, fn) is missing:
      1. Same function name in another schema of the same catalog.
      2. A generic fallback function in the target schema.
      3. A generic fallback function in another schema of the same catalog.
      4. Same function name in ANY other catalog (cross-catalog fallback).
      5. A generic fallback function in ANY other catalog (last resort).
    """
    if not sql_path or not sql_path.exists():
        return 0
    try:
        import hcl2
    except ImportError:
        return 0

    text = tfvars_path.read_text()
    try:
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies", []) or []
    if not policies:
        return 0

    functions_by_schema = _parse_sql_functions_by_schema(sql_path)
    if not functions_by_schema:
        return 0

    # Replacement: (policy_name, old_fn, new_fn, old_sch, new_sch, old_cat, new_cat)
    replacements: list[tuple[str, str, str, str, str, str, str]] = []
    removals: list[str] = []  # policy names to remove (no replacement found)
    for p in policies:
        fn = p.get("function_name", "")
        fn_cat = p.get("function_catalog", "")
        fn_sch = p.get("function_schema", "")
        pname = p.get("name", "")
        if not fn or not fn_cat or not fn_sch:
            continue

        target_fns = functions_by_schema.get((fn_cat, fn_sch), set())
        if fn in target_fns:
            continue  # already valid

        # 1. Same function in another schema of the same catalog
        found = False
        for (cat, sch), fns in functions_by_schema.items():
            if cat == fn_cat and sch != fn_sch and fn in fns:
                replacements.append((pname, fn, fn, fn_sch, sch, fn_cat, fn_cat))
                found = True
                break
        if found:
            continue

        # 2. Generic fallback in target (fn_cat, fn_sch)
        new_fn: str | None = None
        new_sch = fn_sch
        new_cat = fn_cat
        for gfn in _GENERIC_FUNCTION_PREFS:
            if gfn in target_fns:
                new_fn = gfn
                break

        # 3. Generic fallback in another schema of the same catalog
        if not new_fn:
            for (cat, sch), fns in functions_by_schema.items():
                if cat != fn_cat:
                    continue
                for gfn in _GENERIC_FUNCTION_PREFS:
                    if gfn in fns:
                        new_fn = gfn
                        new_sch = sch
                        break
                if new_fn:
                    break

        # 4. Exact function name in ANY other catalog (cross-catalog)
        if not new_fn:
            for (cat, sch), fns in functions_by_schema.items():
                if cat == fn_cat:
                    continue
                if fn in fns:
                    new_fn = fn
                    new_sch = sch
                    new_cat = cat
                    break

        # 5. Generic fallback in ANY other catalog (last resort)
        if not new_fn:
            for (cat, sch), fns in functions_by_schema.items():
                if cat == fn_cat:
                    continue
                for gfn in _GENERIC_FUNCTION_PREFS:
                    if gfn in fns:
                        new_fn = gfn
                        new_sch = sch
                        new_cat = cat
                        break
                if new_fn:
                    break

        if new_fn:
            replacements.append((pname, fn, new_fn, fn_sch, new_sch, fn_cat, new_cat))
        else:
            # No replacement found — mark for removal
            removals.append(pname)
            _POLICY_AUTOFIXES.add(pname)
            print(f"  [AUTOFIX] Removing fgac_policy '{pname}': function '{fn}' not found "
                  f"in SQL file and no suitable replacement available")

    if not replacements and not removals:
        return 0

    section = _find_bracket_section(text, "fgac_policies")
    if section is None:
        return 0
    sec_start, sec_end = section
    section_text = text[sec_start:sec_end]
    blocks = _find_brace_blocks(section_text)

    rewritten = section_text
    fixes = 0
    for blk_start, blk_end in reversed(blocks):
        block_text = rewritten[blk_start:blk_end + 1]
        name_m = re.search(r'^\s*name\s*=\s*"([^"]+)"', block_text, re.MULTILINE)
        if not name_m:
            continue
        pname = name_m.group(1)

        # Remove policies with no replacement available
        if pname in removals:
            # Remove the entire block (including leading comma/whitespace)
            pre = rewritten[:blk_start].rstrip(" \t")
            if pre.endswith(","):
                pre = pre[:-1]
            rewritten = pre + rewritten[blk_end + 1:]
            fixes += 1
            continue

        matching = [r for r in replacements if r[0] == pname]
        if not matching:
            continue
        _, old_fn, new_fn, old_sch, new_sch, old_cat, new_cat = matching[0]

        updated = block_text
        if old_fn != new_fn:
            updated = re.sub(
                rf'(^\s*function_name\s*=\s*"){re.escape(old_fn)}(")',
                rf"\g<1>{new_fn}\g<2>",
                updated, count=1, flags=re.MULTILINE,
            )
        if old_sch != new_sch:
            updated = re.sub(
                rf'(^\s*function_schema\s*=\s*"){re.escape(old_sch)}(")',
                rf"\g<1>{new_sch}\g<2>",
                updated, count=1, flags=re.MULTILINE,
            )
        if old_cat != new_cat:
            updated = re.sub(
                rf'(^\s*function_catalog\s*=\s*"){re.escape(old_cat)}(")',
                rf"\g<1>{new_cat}\g<2>",
                updated, count=1, flags=re.MULTILINE,
            )
        if updated != block_text:
            rewritten = rewritten[:blk_start] + updated + rewritten[blk_end + 1:]
            fixes += 1
            loc_old = f"{old_fn}@{old_cat}.{old_sch}"
            loc_new = f"{new_fn}@{new_cat}.{new_sch}"
            _POLICY_AUTOFIXES.add(pname)
            print(f"  [AUTOFIX] Fixed function ref in policy '{pname}': {loc_old} -> {loc_new}")

    if not fixes:
        return 0

    # Clean up stray commas left behind by block removals
    rewritten = _cleanup_stray_commas(rewritten)

    text = text[:sec_start] + rewritten + text[sec_end:]

    # --- Remove orphaned tag_assignments left by removed policies ----------
    # Collect tag key/value pairs that the removed policies covered.
    removed_tag_pairs: set[tuple[str, str]] = set()
    for pname in removals:
        # Find the original policy in the parsed list and extract its match condition
        for p in policies:
            if p.get("name") == pname:
                for field in ("match_condition", "when_condition"):
                    cond = p.get(field, "") or ""
                    for m in re.finditer(r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", cond):
                        removed_tag_pairs.add((m.group(1), m.group(2)))

    if removed_tag_pairs:
        # Check which of these pairs are still covered by a surviving policy
        surviving_pairs: set[tuple[str, str]] = set()
        for p in policies:
            if p.get("name") in removals:
                continue
            for field in ("match_condition", "when_condition"):
                cond = p.get(field, "") or ""
                for m in re.finditer(r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", cond):
                    surviving_pairs.add((m.group(1), m.group(2)))

        orphaned_pairs = removed_tag_pairs - surviving_pairs
        if orphaned_pairs:
            for tag_key, tag_value in orphaned_pairs:
                # Remove matching tag_assignment lines
                pattern = re.compile(
                    r'[ \t]*\{[^}]*tag_key\s*=\s*"' + re.escape(tag_key)
                    + r'"[^}]*tag_value\s*=\s*"' + re.escape(tag_value)
                    + r'"[^}]*\}\s*,?\s*\n?',
                )
                new_text, n = pattern.subn('', text)
                if n:
                    text = new_text
                    print(f"  [AUTOFIX] Removed {n} orphaned tag_assignment(s) for "
                          f"{tag_key} = '{tag_value}' (policy removed)")

    tfvars_path.write_text(text)
    return fixes


def autofix_fgac_arg_count_mismatch(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Remove FGAC policies whose function arg count mismatches the policy type.

    Column masks (POLICY_TYPE_COLUMN_MASK) require exactly 1 argument.
    Row filters (POLICY_TYPE_ROW_FILTER) require exactly 0 arguments.

    When the LLM generates a row_filter referencing a column mask function (or
    vice versa), Terraform apply fails with 'policy definition requires N
    argument(s) but the referred function takes M argument(s)'.
    """
    if not sql_path or not sql_path.exists():
        return 0
    try:
        import hcl2 as _hcl2
    except ImportError:
        return 0

    text = tfvars_path.read_text()
    try:
        cfg = _hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies", []) or []
    if not policies:
        return 0

    # Parse arg counts from SQL.  Also infer from function name prefix as fallback.
    from validate_abac import parse_sql_function_arg_counts
    fn_arg_counts = parse_sql_function_arg_counts(sql_path)

    # Build lookup of functions by arg count for replacement candidates.
    available_functions = _parse_sql_function_names(sql_path)
    fns_by_args: dict[int, list[str]] = {}
    for fn_name, argc in fn_arg_counts.items():
        fns_by_args.setdefault(argc, []).append(fn_name)

    bad_policies: list[tuple[str, str, str, int]] = []  # (name, fn, ptype, expected_args)
    for p in policies:
        ptype = p.get("policy_type", "")
        fn = p.get("function_name", "")
        pname = p.get("name", "")
        if not fn or not pname:
            continue

        # Expected arg count for the policy type.
        if ptype == "POLICY_TYPE_COLUMN_MASK":
            expected_args = 1
        elif ptype == "POLICY_TYPE_ROW_FILTER":
            expected_args = 0
        else:
            continue

        actual_args = fn_arg_counts.get(fn)
        if actual_args is None:
            continue  # unknown function — let other autofixes handle it
        if actual_args != expected_args:
            bad_policies.append((pname, fn, ptype, expected_args))

    if not bad_policies:
        return 0

    bad_policy_names = {bp[0] for bp in bad_policies}
    # Build per-schema function lookup so replacements stay in the same catalog/schema.
    functions_by_schema = _parse_sql_functions_by_schema(sql_path)

    # Map policy name → (replacement_fn, catalog, schema) if one can be found.
    replacements: dict[str, str] = {}
    for pname, old_fn, ptype, expected_args in bad_policies:
        # Find the policy's catalog/schema to scope replacement candidates
        policy_cat, policy_sch = "", ""
        for p in policies:
            if p.get("name") == pname:
                policy_cat = p.get("function_catalog", "")
                policy_sch = p.get("function_schema", "")
                break

        # Prefer functions in the SAME catalog/schema with the right arg count
        same_schema_fns = functions_by_schema.get((policy_cat, policy_sch), set())
        candidates = sorted(fn for fn in same_schema_fns
                           if fn_arg_counts.get(fn) == expected_args)
        if not candidates:
            # Fallback to any function with the right arg count
            candidates = sorted(fns_by_args.get(expected_args, []))
        # Check if this policy covers numeric/date columns — use type-specific replacement
        policy_match = ""
        for p in policies:
            if p.get("name") == pname:
                policy_match = (p.get("match_condition", "") or "") + " " + (p.get("when_condition", "") or "")
                break
        is_numeric = _condition_numeric_tag_values(policy_match)
        is_date = any(tok in policy_match.lower() for tok in ("dob", "birth", "date"))

        if is_numeric:
            # Numeric columns need type-safe replacement — never fall through
            # to alphabetical (which could pick mask_credit_card_full for amounts).
            if "mask_amount_rounded" in (available_functions or set()):
                replacements[pname] = "mask_amount_rounded"
            # else: leave out of replacements → policy will be removed
        elif is_date:
            # Same rule for DATE columns — mask_date_to_year or nothing.
            if "mask_date_to_year" in (available_functions or set()):
                replacements[pname] = "mask_date_to_year"
            # else: leave out of replacements → policy will be removed
        else:
            # Non-numeric, non-date: semantic matching by tag_value tokens.
            # The naive "first alphabetical mask_*" pick causes systematic
            # category mismatches (e.g. mask_abn used for every string column
            # because it sorts first). Instead, prefer functions whose names
            # share tokens with the tag_value or match_condition.
            prefix = "filter_" if ptype == "POLICY_TYPE_ROW_FILTER" else "mask_"
            typed_candidates = [c for c in candidates if c.startswith(prefix)]
            if typed_candidates:
                # Extract tokens from the policy's tag_value references
                tag_values = re.findall(r"hasTagValue\(\s*'[^']+'\s*,\s*'([^']+)'\s*\)", policy_match)
                tokens = set()
                for tv in tag_values:
                    # Strip common prefixes to get the meaningful tokens
                    normalized = tv.lower().replace("masked_", "").replace("redacted_", "")
                    tokens.update(normalized.split("_"))
                # Score candidates: how many of their name tokens overlap with tag tokens
                def _semantic_score(fn: str) -> int:
                    fn_tokens = set(fn.lower().replace(prefix, "").split("_"))
                    return len(fn_tokens & tokens)
                scored = sorted(typed_candidates, key=lambda fn: (-_semantic_score(fn), fn))
                best = scored[0]
                # Only use it if there's a positive semantic match — otherwise
                # remove the policy rather than pick a random (likely miscategorized)
                # function. The uncovered-tag cleanup will then drop the tag.
                if _semantic_score(best) > 0:
                    replacements[pname] = best
                # else: leave out of replacements → policy will be removed

    # Apply replacements or removals in the file.
    section = _find_bracket_section(text, "fgac_policies")
    if section is None:
        return 0

    sec_start, sec_end = section
    section_text = text[sec_start:sec_end]
    blocks = _find_brace_blocks(section_text)
    if not blocks:
        return 0

    remove_indices: list[int] = []
    rewritten = section_text
    # First pass: replace functions where possible, mark for removal otherwise.
    # Process in reverse to preserve offsets.
    for idx in range(len(blocks) - 1, -1, -1):
        blk_start, blk_end = blocks[idx]
        block_text = rewritten[blk_start:blk_end + 1]
        name_m = re.search(r'name\s*=\s*"([^"]+)"', block_text)
        if not name_m or name_m.group(1) not in bad_policy_names:
            continue
        pname = name_m.group(1)
        if pname in replacements:
            new_fn = replacements[pname]
            fn_m = re.search(r'(function_name\s*=\s*")([^"]+)(")', block_text)
            if fn_m:
                old_fn = fn_m.group(2)
                new_block = block_text[:fn_m.start(2)] + new_fn + block_text[fn_m.end(2):]
                rewritten = rewritten[:blk_start] + new_block + rewritten[blk_end + 1:]
                _POLICY_AUTOFIXES.add(pname)
                print(
                    f"  [AUTOFIX] Replaced function '{old_fn}' → '{new_fn}' in fgac_policy "
                    f"'{pname}' (arg count mismatch)"
                )
            else:
                remove_indices.append(idx)
        else:
            remove_indices.append(idx)

    # Second pass: remove policies that couldn't be fixed.
    # Re-find blocks since replacements may have shifted offsets slightly.
    if remove_indices:
        blocks2 = _find_brace_blocks(rewritten)
        for idx in sorted(remove_indices, reverse=True):
            if idx >= len(blocks2):
                continue
            blk_start, blk_end = blocks2[idx]
            block_text = rewritten[blk_start:blk_end + 1]
            end = blk_end + 1
            while end < len(rewritten) and rewritten[end] in (",", " ", "\t"):
                end += 1
            start = blk_start
            while start > 0 and rewritten[start - 1] in (" ", "\t"):
                start -= 1
            if start > 0 and rewritten[start - 1] == "\n":
                start -= 1
            pname_m = re.search(r'name\s*=\s*"([^"]+)"', block_text)
            fn_m = re.search(r'function_name\s*=\s*"([^"]+)"', block_text)
            pname = pname_m.group(1) if pname_m else "?"
            fn_name = fn_m.group(1) if fn_m else "?"
            rewritten = rewritten[:start] + rewritten[end:]
            _POLICY_AUTOFIXES.add(pname)
            print(
                f"  [AUTOFIX] Removed fgac_policy '{pname}' — function '{fn_name}' "
                f"arg count does not match policy type"
            )

    text = text[:sec_start] + rewritten + text[sec_end:]
    tfvars_path.write_text(text)
    return len(bad_policies)


def autofix_function_category_mismatch(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Fix policies using type-specific functions for columns with mismatched categories."""
    try:
        import hcl2
    except ImportError:
        return 0

    text = tfvars_path.read_text()
    try:
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies", []) or []
    assignments = cfg.get("tag_assignments", []) or []
    if not policies or not assignments:
        return 0

    available_functions = _parse_sql_function_names(sql_path)

    assignments_by_tag: dict[tuple[str, str], list[dict]] = {}
    for ta in assignments:
        if ta.get("entity_type") != "columns":
            continue
        assignments_by_tag.setdefault(
            (ta.get("tag_key", ""), ta.get("tag_value", "")), []
        ).append(ta)

    def _extract_tag_refs(condition: str) -> tuple[list[tuple[str, str]], list[str]]:
        value_refs = re.findall(r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", condition or "")
        key_refs = re.findall(r"hasTag\(\s*'([^']+)'\s*\)", condition or "")
        return value_refs, key_refs

    replacements: list[tuple[str, str, str]] = []
    for p in policies:
        if p.get("policy_type") != "POLICY_TYPE_COLUMN_MASK":
            continue
        fn = p.get("function_name", "")
        if fn in _GENERIC_SAFE_FUNCTIONS and fn != "mask_redact":
            continue
        expected = {"generic"} if fn == "mask_redact" else _FUNCTION_EXPECTED_CATEGORIES.get(fn)
        if not expected:
            continue

        value_refs, key_refs = _extract_tag_refs(p.get("match_condition", ""))
        treatment_functions = {
            item.value: item.masking_function
            for item in load_treatment_config().treatments
        }
        # A gr_treatment policy is already type-checked by the treatment
        # contract. Do not let the generic category repair override its
        # canonical function (which the coverage gate intentionally enforces).
        if any(
            key == "gr_treatment" and treatment_functions.get(value) == fn
            for key, value in value_refs
        ):
            continue
        matched: list[dict] = []
        for key, value in value_refs:
            matched.extend(assignments_by_tag.get((key, value), []))
        for key in key_refs:
            for (tag_key, _), items in assignments_by_tag.items():
                if tag_key == key:
                    matched.extend(items)
        if not matched:
            # No matching tag assignments — but the policy may still have a wrong
            # function (e.g. duplicate _2/_3 policies).  Check the condition keywords
            # to detect type mismatches even without matched assignments.
            cond_raw = p.get("match_condition", "") or ""
            cond = cond_raw.lower()
            cond_is_numeric = _condition_numeric_tag_values(cond_raw)
            cond_is_date = any(tok in cond for tok in ("dob", "birth", "date"))
            if cond_is_numeric and fn != "mask_amount_rounded" and "mask_amount_rounded" in (available_functions or set()):
                replacements.append((p.get("name", ""), fn, "mask_amount_rounded"))
            elif cond_is_date and fn != "mask_date_to_year" and "mask_date_to_year" in (available_functions or set()):
                replacements.append((p.get("name", ""), fn, "mask_date_to_year"))
            continue

        categories = set()
        for ta in matched:
            categories.update(_infer_column_categories_full(ta.get("entity_name", "")))
        is_numeric = "amount" in categories or any(
            _identifier_indicates_numeric_amount(
                str(ta.get("entity_name", "")).rsplit(".", 1)[-1]
            )
            or _identifier_indicates_numeric_amount(str(ta.get("tag_value", "")))
            for ta in matched
        )
        if categories.issubset(expected) and not is_numeric:
            continue

        # Check if the matched columns are numeric/date — if so, replace
        # with the correct type-specific function, not mask_redact (STRING).
        matched_leaf_values = " ".join(
            str(ta.get("entity_name", "")).rsplit(".", 1)[-1]
            + " " + str(ta.get("tag_value", ""))
            for ta in matched
        ).lower()
        is_date = any(tok in matched_leaf_values for tok in (
            "dob", "birth", "date_of_birth", "opened_date", "expiry",
        ))
        if is_numeric:
            type_fn = "mask_amount_rounded"
            if not available_functions or type_fn in available_functions:
                replacements.append((p.get("name", ""), fn, type_fn))
            continue
        if is_date:
            type_fn = "mask_date_to_year"
            if not available_functions or type_fn in available_functions:
                replacements.append((p.get("name", ""), fn, type_fn))
            continue

        generic_fn = None
        for gfn in _GENERIC_FUNCTION_PREFS:
            if not available_functions or gfn in available_functions:
                generic_fn = gfn
                break
        if generic_fn:
            replacements.append((p.get("name", ""), fn, generic_fn))

    if not replacements:
        return 0

    section = _find_bracket_section(text, "fgac_policies")
    if section is None:
        return 0
    sec_start, sec_end = section
    section_text = text[sec_start:sec_end]
    blocks = _find_brace_blocks(section_text)

    rewritten = section_text
    fixes = 0
    for blk_start, blk_end in reversed(blocks):
        block_text = rewritten[blk_start:blk_end + 1]
        name_m = re.search(r'^\s*name\s*=\s*"([^"]+)"', block_text, re.MULTILINE)
        if not name_m:
            continue
        pname = name_m.group(1)

        matching = [r for r in replacements if r[0] == pname]
        if not matching:
            continue
        _, old_fn, new_fn = matching[0]

        updated = re.sub(
            rf'(^\s*function_name\s*=\s*"){re.escape(old_fn)}(")',
            rf"\g<1>{new_fn}\g<2>",
            block_text, count=1, flags=re.MULTILINE,
        )
        if updated != block_text:
            rewritten = rewritten[:blk_start] + updated + rewritten[blk_end + 1:]
            fixes += 1
            _POLICY_AUTOFIXES.add(pname)
            print(
                f"  [AUTOFIX] Fixed function category mismatch in policy '{pname}': "
                f"'{old_fn}' -> '{new_fn}'"
            )

    if not fixes:
        return 0

    text = text[:sec_start] + rewritten + text[sec_end:]
    tfvars_path.write_text(text)
    return fixes


def autofix_untagged_pii_columns(
    tfvars_path: Path,
    ddl_path: Path | None = None,
    sql_path: Path | None = None,
    classification_source: SensitivitySource | None = None,
    agent_footprint: list[dict] | None = None,
    authoritative_classification: bool = False,
) -> int:
    """Detect PII/sensitive columns in the DDL that the LLM forgot to tag.

    Scans the fetched DDL for column names matching known PII patterns and
    adds tag_assignment entries for any that are missing.  This prevents the
    common failure where the LLM generates groups and policies but omits
    tag assignments for obvious columns like email, phone, or address.

    Sensitivity per column is resolved through the :class:`SensitivitySource`
    interface: when ``classification_source`` supplies native UC Data
    Classification (``class.*``) findings for a column, those are authoritative;
    otherwise the deterministic DDL name-pattern inference (the LLM path's
    backstop, wrapped as :class:`LLMSource`) decides.  Every added assignment is
    logged with the source that produced it.  When ``classification_source`` is
    ``None`` (the default), the result is identical to the legacy name-pattern
    behaviour.

    Returns the number of tag assignments added.
    """
    # Find DDL file
    if not ddl_path or not ddl_path.exists():
        if sql_path and sql_path.exists():
            ddl_path = sql_path.parent / "ddl" / "_fetched.sql"
            if not ddl_path.exists():
                ddl_path = sql_path.parent.parent / "ddl" / "_fetched.sql"
    if not ddl_path or not ddl_path.exists():
        return 0

    try:
        import hcl2 as _hcl2
    except ImportError:
        return 0

    text = tfvars_path.read_text()
    try:
        cfg = _hcl2.loads(text)
    except Exception:
        return 0

    # Build set of already-tagged columns
    existing_tags: set[str] = set()
    for ta in cfg.get("tag_assignments", []) or []:
        if ta.get("entity_type") == "columns":
            existing_tags.add(ta.get("entity_name", ""))

    # Parse DDL to extract catalog.schema.table.column names
    ddl_text = ddl_path.read_text()
    # Match CREATE TABLE catalog.schema.table (...columns...)
    table_pattern = re.compile(
        r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+([\w.]+)\s*\((.*?)\)\s*(?:USING|;|\Z)",
        re.IGNORECASE | re.DOTALL,
    )

    all_columns: list[tuple[str, str]] = []  # (full_name, column_name)
    for m in table_pattern.finditer(ddl_text):
        table_fqn = m.group(1)  # catalog.schema.table
        cols_block = m.group(2)
        for line in cols_block.split("\n"):
            line = line.strip().rstrip(",")
            if not line or line.startswith("--") or line.startswith(")"):
                continue
            parts = line.split()
            if len(parts) >= 2:
                col_name = parts[0].strip("`\"")
                if col_name.upper() in ("CONSTRAINT", "PRIMARY", "FOREIGN", "UNIQUE", "CHECK"):
                    continue
                full_name = f"{table_fqn}.{col_name}"
                all_columns.append((full_name, col_name.lower()))

    if not all_columns:
        return 0

    # A live native-classification run is authoritative for the whole declared
    # footprint.  Remove LLM-produced sensitivity assignments first so they
    # cannot suppress or augment the real class.* inventory.  Non-sensitivity
    # governance assignments (for example row-scope tags) are preserved.
    if authoritative_classification and classification_source is not None:
        treatment_cfg = load_treatment_config()
        sensitivity_sources = {
            source for treatment in treatment_cfg.treatments for source in treatment.sources
        }
        sensitivity_keys = {key for key, _ in sensitivity_sources}
        all_column_names = {full for full, _ in all_columns}
        assignments = cfg.get("tag_assignments", []) or []
        retained_assignments = [
            assignment for assignment in assignments
            if not (
                assignment.get("entity_type") == "columns"
                and assignment.get("entity_name") in all_column_names
                and assignment.get("tag_key") in sensitivity_keys
            )
        ]
        if len(retained_assignments) != len(assignments):
            text = _replace_bracket_section(
                text,
                "tag_assignments",
                [_render_tag_assignment_block(item) for item in retained_assignments],
            )
            assignments = retained_assignments
            existing_tags = {
                item.get("entity_name", "") for item in assignments
                if item.get("entity_type") == "columns"
            }

    # Check which masking functions are available in the SQL file.
    # Only add financial tags (rounded_amounts) if mask_amount_rounded is available,
    # and only add date tags (masked_dob) if mask_date_to_year is available.
    # Without the required function, the tag assignment would be uncovered.
    available_fns: set[str] = set()
    if sql_path and sql_path.exists():
        available_fns = set(re.findall(
            r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\S+\.)*(\w+)\s*\(",
            sql_path.read_text(), re.IGNORECASE,
        ))

    # Filter patterns: only include tags that have at least one covering function
    # available in the SQL file. Without a covering function, the tag assignment
    # would be uncovered and cause validation failure.
    def _any_covering_fn_available(tag_value: str) -> bool:
        required = _PII_TAG_REQUIRED_FUNCTIONS.get(tag_value)
        if required is None:
            return True  # unknown tag — pass through
        if not available_fns:
            return True  # no SQL file yet — don't over-filter
        return any(fn in available_fns for fn in required)

    active_patterns = [
        (hints, key, val) for hints, key, val in _PII_COLUMN_TAG_MAP
        if _any_covering_fn_available(val)
    ]
    if "mask_amount_rounded" in available_fns:
        active_patterns.extend(_FINANCIAL_COLUMN_TAG_MAP)
    active_exact_patterns = [
        (hints, key, val) for hints, key, val in _PII_EXACT_COLUMN_TAG_MAP
        if _any_covering_fn_available(val)
    ]

    # Resolve each untagged column's sensitivity through the SensitivitySource
    # interface.  The deterministic DDL name-pattern matcher below is the LLM
    # path's backstop, wrapped as an LLMSource; native classification (when
    # supplied) takes precedence per column via select_findings.
    col_name_by_full = dict(all_columns)
    candidate_columns = [
        full for full, _ in all_columns
        if authoritative_classification or full not in existing_tags
    ]
    if agent_footprint is not None:
        # The same canonical footprint that selected the classification tables
        # also supplies the coverage-gate denominator at column granularity.
        candidate_columns = [
            column for column in candidate_columns
            if footprint_contains_column(agent_footprint, column)
        ]

    def _ddl_pattern_infer(cols: list[str]) -> list[Finding]:
        out: list[Finding] = []
        for full_name in cols:
            col_name = col_name_by_full.get(full_name, full_name.split(".")[-1].lower())
            exact = next((p for p in active_exact_patterns if col_name in p[0]), None)
            if exact is not None:
                out.append(Finding(
                    entity_name=full_name, tag_key=exact[1], tag_value=exact[2],
                    source=_SRC_LLM, detail=col_name,
                ))
                continue
            for hints, tag_key, tag_value in active_patterns:
                if col_name in hints or any(h in col_name for h in hints):
                    out.append(Finding(
                        entity_name=full_name,
                        tag_key=tag_key,
                        tag_value=tag_value,
                        source=_SRC_LLM,
                        detail=col_name,
                    ))
                    break  # first match wins
        return out

    llm_source = LLMSource(_ddl_pattern_infer)
    if authoritative_classification and classification_source is not None:
        findings = classification_source.findings_for(candidate_columns)
    else:
        findings = select_findings(candidate_columns, classification_source, llm_source)

    # Never discard an authoritative classification finding because protection
    # is incomplete. Preserve it in generated config so the blocking coverage
    # gate can reject the gap and show the operator exactly what must be fixed.

    # Surface natively-classified columns we could not tag (unmapped class.*
    # semantic), so a reviewer / coverage gate sees that authority was claimed
    # but no governed tag applied.  These columns are still NOT handed to the LLM
    # (select_findings claimed them), preventing a silent LLM override.
    unmapped_findings: list[tuple[str, str]] = []
    if classification_source is not None and hasattr(classification_source, "unmapped_columns"):
        unmapped_findings = classification_source.unmapped_columns(candidate_columns)
        for entity_name, semantic in unmapped_findings:
            print(
                f"  [SENSITIVITY] Column {entity_name} carries native "
                f"class.{semantic} with no governed mapping — left untagged "
                "(LLM override suppressed)"
            )

    if not findings and not unmapped_findings:
        return 0

    # Native classification can report multiple semantics for one column (for
    # example email + phone + name in free text). Several semantics can map to
    # the same governed tag key, but UC permits only one value per key/entity.
    # Collapse same-key collisions using Option-B's configured precedence.
    # Findings from different tag families remain intact so the later treatment
    # derivation can still resolve cross-family precedence (for example PII + PCI).
    treatment_cfg = load_treatment_config()
    treatment_rank = {
        source: rank
        for rank, treatment in enumerate(treatment_cfg.treatments)
        for source in treatment.sources
    }
    findings_by_key: dict[tuple[str, str], list[Finding]] = {}
    for finding in findings:
        key = (finding.entity_name, finding.tag_key)
        findings_by_key.setdefault(key, []).append(finding)
    collapsed: dict[tuple[str, str], Finding] = {}
    for key, candidates in findings_by_key.items():
        current = min(
            candidates,
            key=lambda finding: treatment_rank.get(
                (finding.tag_key, finding.tag_value), len(treatment_rank)
            ),
        )
        # Domain-specific partial masks are unsafe for narrative text that the
        # native classifier says contains several different PII semantics. Use
        # a canonical full-redaction value instead of applying (for example)
        # an email parser to a sentence containing an embedded email and phone.
        if key[1] == "pii_level" and len({f.tag_value for f in candidates}) > 1:
            current = Finding(
                entity_name=current.entity_name,
                tag_key="pii_level",
                tag_value="redacted_mixed",
                source=current.source,
                detail="multi-semantic native PII",
            )
        collapsed[key] = current
    collapsed_findings = list(collapsed.values())
    new_assignments: list[dict] = [f.as_assignment() for f in collapsed_findings]

    # Inject new tag assignments into the HCL text
    # Find the tag_assignments section and append before the closing ]
    ta_section = re.search(r"(tag_assignments\s*=\s*\[)(.*?)(\])", text, re.DOTALL)
    if not ta_section:
        return 0

    insert_pos = ta_section.end(2)  # before the ]

    # Ensure the last existing entry has a trailing comma to prevent
    # "missing comma" HCL syntax errors when we append new entries.
    preceding = text[ta_section.end(1):insert_pos].rstrip()
    if preceding and preceding.endswith("}") and not preceding.endswith("},"):
        last_brace_idx = ta_section.end(1) + len(preceding) - 1
        text = text[:last_brace_idx + 1] + "," + text[last_brace_idx + 1:]
        # Re-find section since text shifted by 1 character
        ta_section = re.search(r"(tag_assignments\s*=\s*\[)(.*?)(\])", text, re.DOTALL)
        insert_pos = ta_section.end(2)

    lines = []
    for f in collapsed_findings:
        lines.append(
            f'  {{ entity_type = "columns", entity_name = "{f.entity_name}", '
            f'tag_key = "{f.tag_key}", tag_value = "{f.tag_value}" }},'
        )
        print(
            f"  [AUTOFIX] Added tag_assignment: {f.entity_name} "
            f"({f.tag_key} = '{f.tag_value}') [source: {f.source}]"
        )

    markers = [
        f"# gr.classification_unmapped: {entity_name}|class.{semantic}"
        for entity_name, semantic in unmapped_findings
    ]
    injection = "\n" + "\n".join(markers + lines) + "\n"
    text = text[:insert_pos] + injection + text[insert_pos:]
    tfvars_path.write_text(text)
    return len(collapsed_findings)


def load_groups_from_account_config(*, announce: bool = True) -> list[str]:
    """Load existing group names from the shared account abac.auto.tfvars.

    Returns an empty list if the file doesn't exist or has no groups.
    The account config lives at <env_parent>/account/abac.auto.tfvars
    relative to the current working directory.
    """
    account_abac = WORK_DIR.parent / "account" / "abac.auto.tfvars"
    if not account_abac.exists():
        return []
    try:
        import hcl2
        with open(account_abac) as f:
            cfg = hcl2.load(f)
        groups = cfg.get("groups") or {}
        if isinstance(groups, dict) and groups:
            names = list(groups.keys())
            if announce:
                print(f"  Auto-loaded {len(names)} group(s) from account config.")
            return names
    except Exception as e:
        print(f"  WARNING: Could not read account groups from {account_abac}: {e}")
    return []


def preflight_consume_groups(referenced, existing, *, create_groups: bool = False) -> None:
    """Consume-by-default group-existence preflight.

    In the default (consume) path, every referenced access-tier group must
    already exist as an IdP-synced account group; otherwise raise
    :class:`GroupPreflightError` naming the missing group(s) with an actionable
    remediation. In the opt-in create/greenfield path (``create_groups=True``)
    this is a no-op, since GenieRails mints the groups itself.
    """
    if create_groups:
        return
    missing = find_missing_idp_groups(referenced, existing)
    if not missing:
        return
    bullets = "".join(f"    - {g}\n" for g in missing)
    raise GroupPreflightError(
        "IdP group preflight failed — the following access-tier group(s) are "
        "referenced but are NOT synced from your identity provider into the "
        "Databricks account:\n"
        f"{bullets}"
        "\nGenieRails consumes IdP-owned groups by default and does not create "
        "them. To fix this:\n"
        "  - Enable AIM (or SCIM where AIM is unavailable) so your IdP syncs "
        "these groups into the account, then re-run; or\n"
        "  - Pass the exact existing group names via --groups "
        "'<tier1>,<tier2>,...' (the group->tier mapping); or\n"
        "  - For a demo/greenfield deployment with no IdP, re-run with "
        "--create-groups so GenieRails mints the groups (account layer "
        "manage_groups = true)."
    )


def list_account_group_names(auth_cfg: dict) -> list[str] | None:
    """Best-effort list of account-level group display names via the Databricks SDK.

    Returns ``None`` (preflight is then skipped with a warning) when the SDK or
    account credentials are unavailable, so generation still works offline / in
    workspace-only setups. Returns a (possibly empty) list on success.
    """
    try:
        from databricks.sdk import AccountClient
    except Exception:
        return None

    # Same default as the Terraform roots; Azure sets databricks_account_host.
    host = auth_cfg.get("databricks_account_host") or "https://accounts.cloud.databricks.com"
    account_id = auth_cfg.get("databricks_account_id")
    client_id = auth_cfg.get("databricks_client_id")
    client_secret = auth_cfg.get("databricks_client_secret")
    if not (host and account_id and client_id and client_secret):
        return None

    try:
        ac = AccountClient(
            host=host,
            account_id=account_id,
            client_id=client_id,
            client_secret=client_secret,
            auth_type="oauth-m2m",
        )
        return [g.display_name for g in ac.groups.list() if g.display_name]
    except Exception as e:
        print(f"  WARNING: Could not list account groups for IdP preflight: {e}")
        return None


def bootstrap_per_space_dirs(out_dir: Path, auth_cfg: dict, hcl_text: str) -> None:
    """After a full generation, extract each space's genie_space_configs entry
    and write it to generated/spaces/<key>/abac.auto.tfvars.

    This bootstraps the per-space directory structure so that subsequent
    per-space generation runs can patch individual spaces without touching others.
    """
    import hcl2
    import io

    # Prefer reading from the assembled on-disk file so that autofix-added
    # fields (e.g. from autofix_genie_config_fields) are included.  Fall back
    # to the raw hcl_text if the file hasn't been written yet.
    assembled_path = out_dir / "abac.auto.tfvars"
    source_text = assembled_path.read_text() if assembled_path.exists() else hcl_text

    try:
        parsed = hcl2.load(io.StringIO(source_text))
        genie_cfgs = parsed.get("genie_space_configs") or {}
    except Exception as e:
        print(f"  WARNING: Could not parse genie_space_configs for bootstrap: {e}")
        return

    if isinstance(genie_cfgs, list):
        genie_cfgs = genie_cfgs[0] if genie_cfgs and isinstance(genie_cfgs[0], dict) else {}

    if not isinstance(genie_cfgs, dict):
        genie_cfgs = {}

    id_to_name = parsed.get("genie_space_id_to_name") or {}
    if isinstance(id_to_name, list):
        id_to_name = id_to_name[0] if id_to_name and isinstance(id_to_name[0], dict) else {}

    configured_spaces = auth_cfg.get("genie_spaces", []) or []
    spaces_dir = out_dir / "spaces"
    try:
        folders, notes = resolve_space_folders(configured_spaces, id_to_name, spaces_dir, genie_cfgs)
    except SpaceFolderError as e:
        print(f"\nERROR: {e}")
        print("  generated/abac.auto.tfvars was written; only the per-agent folders were not updated.")
        sys.exit(1)
    if not folders:
        return
    for note in notes:
        print(f"  NOTE: {note}")

    written: list[Path] = []
    for folder in folders:
        space_name = folder.name
        cfg = genie_cfgs.get(space_name)
        if not isinstance(cfg, dict):
            cfg = dict(folder.config or {})
            cfg.setdefault("title", space_name)
        space_dir = spaces_dir / folder.key
        space_dir.mkdir(parents=True, exist_ok=True)

        space_abac = space_dir / "abac.auto.tfvars"
        written.append(space_abac)
        content = (
            "# ============================================================================\n"
            f"# Per-space config for: {space_name}\n"
            + _BOOTSTRAP_MARKER + " Re-run: make generate SPACE=\"" + space_name + "\"\n"
            "# to regenerate only this space without touching others.\n"
            "# ============================================================================\n\n"
            + format_genie_space_configs_hcl({space_name: cfg})
            + "\n"
        )
        space_abac.write_text(content)

    for stale_dir in {spaces_dir / key for f in folders for key in f.stale_keys}:
        _remove_bootstrap_stub(stale_dir)

    base = out_dir.parent
    print("  Per-agent config: " + ", ".join(
        str(p.relative_to(base)) if p.is_relative_to(base) else str(p) for p in written
    ))


def resolve_space_folders(
    configured_spaces: list, id_to_name: dict, spaces_dir: Path, extra_names=()
) -> tuple[list[SpaceFolder], list[str]]:
    """Pick one generated/spaces/<key>/ folder per agent, or raise SpaceFolderError.

    The key is the sanitized canonical name (an imported agent's title, from
    genie_space_id_to_name). When distinct names sanitize to the same key,
    every agent in that group gets "<key>--<genie_space_id>" (or
    "--new_<name hash>" for an agent not created yet), so the choice depends
    only on identity, never list order; a shared bare folder with real
    content is an error.

    An agent's folder name can change between runs: an imported agent was
    once named after its raw ID, a new agent's "--new_<hash>" becomes
    "--<id>" once it is created, and a collision group can shrink back to a
    bare key. Every name the agent's identity could have produced is a
    candidate. A folder with real content claimed by more than one agent is
    an error (ownership is never guessed). Otherwise, per agent: if exactly
    one candidate has real content, keep using it (with a note); if none
    does, use the current name; if two or more do, it is an error. Errors are
    raised before anything is written. A bootstrap stub is removed only by
    the agent that owns it, and never while any agent uses it. Folder names are local to generate/merge only: no Terraform root
    reads generated/spaces/, so they never affect resource keys (Terraform's
    own "--" keys are separate).
    """
    folders: list[SpaceFolder] = []
    notes: list[str] = []
    seen_ids: dict[str, str] = {}
    for sp in configured_spaces:
        name = canonical_space_name(sp, id_to_name)
        if not name:
            continue
        space_id = sp.get("genie_space_id") or ""
        if name in seen_ids:
            raise SpaceFolderError(
                f"Genie agents {seen_ids[name] or '(new)'} and {space_id or '(new)'} are both "
                f"named {name!r}. Give one of them a distinct name in its genie_spaces entry "
                "(name = \"...\") in env.auto.tfvars, then re-run make generate."
            )
        seen_ids[name] = space_id
        folders.append(SpaceFolder(name, space_id, sanitize_space_key(name), sp.get("config")))

    for name in extra_names:
        if name not in seen_ids:
            seen_ids[name] = ""
            folders.append(SpaceFolder(name, "", sanitize_space_key(name), None))

    # Collisions: suffix EVERY member of the group with its stable identity, so
    # reordering genie_spaces never swaps which agent owns which folder.
    groups: dict[str, list[SpaceFolder]] = {}
    for folder in folders:
        groups.setdefault(folder.key, []).append(folder)
    for key, members in groups.items():
        if len(members) > 1:
            for member in members:
                member.key = f"{key}--{_identity_suffix(member)}"

    # Every folder name each agent's identity could have produced, and which
    # agents claim each name. All checks run before anything is written.
    candidates = {id(f): _candidate_keys(f) for f in folders}
    claims: dict[str, list[SpaceFolder]] = {}
    for folder in folders:
        for key in candidates[id(folder)]:
            claims.setdefault(key, []).append(folder)
    for key, owners in claims.items():
        if len(owners) > 1 and _has_real_content(spaces_dir / key):
            current = next((o for o in owners if o.key == key), None)
            if current:
                others = [o for o in owners if o is not current]
                raise SpaceFolderError(
                    f"generated/spaces/{key}/ has per-agent content and is the folder for "
                    f"{_describe(current)}, but it is also an earlier folder name for "
                    + ", ".join(_describe(o) for o in others)
                    + ", so it is unclear whose content it is. If it belongs to "
                    + " or ".join(f"{o.name!r}, move it to generated/spaces/{o.key}/" for o in others)
                    + f". If it belongs to {current.name!r}, give that agent a distinct name "
                    "(name = \"...\") in env.auto.tfvars and rename the folder to match. "
                    "Then re-run make generate."
                )
            who = ", ".join(_describe(o) for o in owners)
            targets = ", ".join(f"generated/spaces/{o.key}/" for o in owners)
            raise SpaceFolderError(
                f"generated/spaces/{key}/ has per-agent content but is shared by {who}. "
                f"Each now gets its own folder ({targets}). Move the content into the folder "
                f"of the agent it belongs to, delete generated/spaces/{key}/, then re-run make generate."
            )

    for folder in folders:
        earlier = [k for k in candidates[id(folder)] if k != folder.key]
        real = [k for k in [folder.key, *earlier] if _has_real_content(spaces_dir / k)]
        if len(real) > 1:
            keep, others = real[0], real[1:]
            listed = [f"generated/spaces/{k}/" for k in [*others, keep]]
            listed = ", ".join(listed[:-1]) + f" and {listed[-1]} " + ("both" if len(listed) == 2 else "all")
            others_text = ", ".join(f"generated/spaces/{k}/" for k in others)
            raise SpaceFolderError(
                f"{listed} hold per-agent content for {_describe(folder)}. Keep generated/spaces/{keep}/: "
                f"move or merge anything you still need from {others_text} into it, "
                f"delete {others_text}, then re-run make generate."
            )
        if real and real[0] != folder.key:
            notes.append(
                f"keeping generated/spaces/{real[0]}/ for {folder.name!r} (it has per-agent content)."
            )
            folder.key = real[0]

    in_use: dict[str, SpaceFolder] = {}
    for folder in folders:
        if folder.key in in_use:
            raise SpaceFolderError(
                f"Genie agents {_describe(in_use[folder.key])} and {_describe(folder)} would share "
                f"generated/spaces/{folder.key}/. Check their genie_space_id values in env.auto.tfvars, "
                "or give one of them a distinct name (name = \"...\"), then re-run make generate."
            )
        in_use[folder.key] = folder

    # A leftover name is cleaned up only by the one agent that owns it: its
    # sole claimant, or the claimant its bootstrap stub was written for.
    for key, owners in claims.items():
        if key in in_use:
            continue
        if len(owners) > 1:
            stub_for = _bootstrap_stub_owner(spaces_dir / key)
            owners = [o for o in owners if o.name == stub_for]
        if len(owners) == 1:
            owners[0].stale_keys.append(key)
    return folders, notes


def _candidate_keys(folder: "SpaceFolder") -> list[str]:
    """The agent's current folder name, then names it may have had before:
    its raw ID (before folders used titles), its "--new_<hash>" collision
    name (before it was created), and its bare or "--<id>" name (before its
    collision group grew or shrank)."""
    base = sanitize_space_key(folder.name)
    keys = [folder.key]
    if folder.space_id:
        keys += [sanitize_space_key(folder.space_id), f"{base}--new_{_name_hash(folder.name)}"]
    keys.append(f"{base}--{_identity_suffix(folder)}" if folder.key == base else base)
    return list(dict.fromkeys(keys))


def _identity_suffix(folder: "SpaceFolder") -> str:
    """Stable per-agent folder suffix: the genie_space_id, else a hash of the
    (unique) canonical name for an agent that doesn't exist yet."""
    if folder.space_id:
        return sanitize_space_key(folder.space_id)
    return "new_" + _name_hash(folder.name)


def _name_hash(name: str) -> str:
    return hashlib.sha256(name.encode()).hexdigest()[:8]


def run_validation(
    out_dir: Path,
    countries: list[str] | None = None,
    industries: list[str] | None = None,
) -> bool:
    """Run validate_abac.py on the generated files. Returns True if passed."""
    validator = SCRIPT_DIR / "validate_abac.py"
    resolved_out_dir = out_dir.resolve()
    tfvars_path = resolved_out_dir / "abac.auto.tfvars"
    sql_path = resolved_out_dir / "masking_functions.sql"

    if not validator.exists():
        print("\n  [SKIP] validate_abac.py not found — skipping validation")
        return True

    cmd = [sys.executable, str(validator), str(tfvars_path)]
    if sql_path.exists():
        cmd.append(str(sql_path))
    # Keep both positional paths before options. Python <=3.11 argparse does
    # not reliably resume an optional positional after parsing options.
    cmd.extend(["--summary-label", "generate"])
    if os.environ.get("VERBOSE") == "1":
        cmd.append("--verbose")
    if countries:
        cmd.extend(["--country", ",".join(countries)])
    if industries:
        cmd.extend(["--industry", ",".join(industries)])

    print("\n  Running validation...\n")
    result = subprocess.run(cmd, cwd=str(WORK_DIR))
    return result.returncode == 0


def _run_delta_mode(auth_file: Path) -> None:
    """Incremental schema-drift classification: detect drift, remove stale, classify new."""
    from scripts.audit_schema_drift import (
        extract_managed_tables, resolve_governed_keys,
        extract_config_tag_assignments, detect_forward_drift,
        detect_reverse_drift, _get_sdk_client, _get_warehouse_id,
    )

    env_dir = Path.cwd()
    gen_abac = env_dir / "generated" / "abac.auto.tfvars"
    da_abac = env_dir / "data_access" / "abac.auto.tfvars"
    target_abac = gen_abac if gen_abac.exists() else da_abac

    print("=" * 60)
    print("  ABAC Delta Generator (incremental schema-drift mode)")
    print("=" * 60)

    managed_tables = extract_managed_tables(env_dir)
    if not managed_tables:
        print("  No managed tables found — nothing to do.")
        return

    governed_keys = resolve_governed_keys(env_dir)
    print(f"  Governed keys: {governed_keys}")

    config_assignments = extract_config_tag_assignments(env_dir)

    w = _get_sdk_client(env_dir)
    warehouse_id = _get_warehouse_id(env_dir, w)
    if not warehouse_id:
        print("  ERROR: No SQL warehouse available.")
        sys.exit(1)

    # ── Reverse drift: remove stale assignments ──────────────────────────
    reverse = detect_reverse_drift(w, warehouse_id, managed_tables, config_assignments)
    if reverse and target_abac.exists():
        removed = remove_stale_assignments(target_abac, reverse)
        if removed:
            print(f"\n  Removed {removed} stale tag_assignment(s) from {target_abac.name}:")
            for entity in reverse:
                print(f"    {entity}")

    # ── Forward drift: detect new untagged columns ───────────────────────
    forward = detect_forward_drift(w, warehouse_id, managed_tables, governed_keys)
    if not forward:
        if reverse:
            print("\n  No new untagged columns — done.")
            print("  Run 'make apply' to deploy the stale-removal changes.")
        else:
            print("\n  No schema drift detected — nothing to do.")
        return

    print(f"\n  Detected {len(forward)} untagged sensitive column(s):")
    for cat, sch, tbl, col, _ in forward:
        print(f"    {cat}.{sch}.{tbl}.{col}")

    # ── Load governed key/value universe for LLM constraint ──────────────
    governed_kv: dict[str, list[str]] = {}
    for source_path in [
        env_dir.parent / "account" / "abac.auto.tfvars",
        da_abac,
        env_dir / "generated" / "abac.auto.tfvars",
    ]:
        if not source_path.exists():
            continue
        try:
            import hcl2
            with open(source_path) as f:
                cfg = hcl2.load(f)
            for tp in cfg.get("tag_policies", []):
                k = tp.get("key", "")
                if k and k not in governed_kv:
                    governed_kv[k] = tp.get("values", [])
            if not governed_kv:
                for ta in cfg.get("tag_assignments", []):
                    k = ta.get("tag_key", "")
                    v = ta.get("tag_value", "")
                    if k:
                        governed_kv.setdefault(k, [])
                        if v and v not in governed_kv[k]:
                            governed_kv[k].append(v)
            if governed_kv:
                break
        except Exception:
            continue

    if not governed_kv:
        print("  ERROR: Could not resolve governed key/value universe from any config.")
        sys.exit(1)

    drifted_column_fqns = {
        f"{cat}.{sch}.{tbl}.{col}" for cat, sch, tbl, col, _ in forward
    }

    # ── Build constrained LLM prompt ────────────────────────────────────
    column_lines = "\n".join(
        f"  - {cat}.{sch}.{tbl}.{col}" + (f"  (comment: {cmt})" if cmt else "")
        for cat, sch, tbl, col, cmt in forward
    )
    kv_lines = "\n".join(
        f"  {k}: {v}" for k, v in governed_kv.items()
    )

    prompt = (
        "You are a data governance assistant. Classify the following new columns.\n\n"
        "Output ONLY a list of tag_assignment HCL blocks. Do not output tag_policies, "
        "groups, fgac_policies, or any other sections.\n\n"
        f"Use ONLY these tag keys and their allowed values:\n{kv_lines}\n\n"
        "Do not invent new keys or values.\n\n"
        f"Columns to classify:\n{column_lines}\n\n"
        "Output format (HCL, one block per column):\n"
        "  {\n"
        '    entity_type = "columns"\n'
        '    entity_name = "catalog.schema.table.column"\n'
        '    tag_key     = "<key>"\n'
        '    tag_value   = "<value>"\n'
        "  },\n"
    )

    auth_cfg = load_auth_config(auth_file)
    configure_databricks_env(auth_cfg)

    print(f"\n  Classifying via LLM (incremental, constrained to {len(governed_kv)} governed keys)...")

    provider_cfg = PROVIDERS["databricks"]
    call_fn = provider_cfg["call"]
    model = resolve_model("databricks")
    response_text = call_with_retries(call_fn, prompt, model, 3)

    # ── Parse LLM response into tag_assignments ─────────────────────────
    new_assignments: list[dict] = []
    for m in re.finditer(
        r'entity_type\s*=\s*"([^"]+)"[^}]*?'
        r'entity_name\s*=\s*"([^"]+)"[^}]*?'
        r'tag_key\s*=\s*"([^"]+)"[^}]*?'
        r'tag_value\s*=\s*"([^"]+)"',
        response_text, re.DOTALL,
    ):
        new_assignments.append({
            "entity_type": m.group(1),
            "entity_name": m.group(2),
            "tag_key": m.group(3),
            "tag_value": m.group(4),
        })

    if not new_assignments:
        print("  WARNING: LLM returned no parseable tag_assignments.")
        return

    # ── Validate ─────────────────────────────────────────────────────────
    errors = validate_delta_assignments(new_assignments, governed_kv, drifted_column_fqns)
    if errors:
        print(f"\n  ERROR: LLM output failed validation ({len(errors)} issue(s)):")
        for err in errors:
            print(f"    - {err}")
        sys.exit(1)

    print(f"  Validated: {len(new_assignments)} new tag_assignment(s), all keys/values within policy")

    # ── Merge ────────────────────────────────────────────────────────────
    if not target_abac.exists():
        target_abac.parent.mkdir(parents=True, exist_ok=True)
        target_abac.write_text("tag_assignments = [\n]\n")

    added = merge_delta_assignments(target_abac, new_assignments)
    print(f"  Merged {added} new assignment(s) into {target_abac}")
    print("  Run 'make apply' to deploy.")
    print("=" * 60)


def post_generate_semantic_check(tfvars_path: Path, auth_cfg: dict, mode: str = "") -> list[str]:
    """Check generated config for known LLM failure modes that autofix can't handle.

    Returns a list of error strings (empty = all checks passed).
    Called after autofixes but before validation to catch issues early
    and allow the caller to retry the LLM call.
    """
    errors: list[str] = []

    try:
        import hcl2 as _hcl2
        cfg = _hcl2.loads(tfvars_path.read_text())
    except Exception:
        return errors, []  # can't parse — let validation handle it

    # Check 1: genie_space_configs present when genie_spaces is configured.
    # This is a WARNING not an error — autofix_missing_genie_space_entries
    # handles it.  Don't trigger a retry for this since the autofix adds the
    # entries and the retry would overwrite them.
    warnings: list[str] = []
    genie_spaces = auth_cfg.get("genie_spaces", [])
    if genie_spaces:
        gsc = cfg.get("genie_space_configs") or {}
        if not gsc:
            warnings.append(
                "genie_space_configs section missing from LLM output "
                f"(expected for {len(genie_spaces)} configured genie_space(s))"
            )

    # Check 1b: tag_assignments and fgac_policies must not be empty when tables
    # are configured.  An empty governance config means the LLM produced an
    # incomplete response (e.g. only groups + tag_policies without the FGAC
    # sections), which would wipe all existing governance on apply.
    # Skip in genie mode — 0 tag_assignments is correct (governance team manages ABAC).
    uc_tables = list(auth_cfg.get("uc_tables") or [])
    if not uc_tables:
        for gs in auth_cfg.get("genie_spaces", []):
            uc_tables.extend(gs.get("uc_tables", []))
    if uc_tables and mode != "genie":
        ta = cfg.get("tag_assignments", []) or []
        fp = cfg.get("fgac_policies", []) or []
        if not ta and not fp:
            errors.append(
                f"Generated config has 0 tag_assignments and 0 fgac_policies "
                f"but {len(uc_tables)} table(s) are configured. "
                f"This is incomplete output — regenerate with full content."
            )

    # Check 2: tag_assignment values are valid for their key in the live policy
    live = _fetch_live_tag_policy_values(auth_cfg)
    if live:
        for ta in cfg.get("tag_assignments", []):
            key = ta.get("tag_key", "")
            val = ta.get("tag_value", "")
            if key in live and val and val not in live[key]:
                file_policies = cfg.get("tag_policies", [])
                file_vals = set()
                for tp in file_policies:
                    if tp.get("key") == key:
                        file_vals = set(tp.get("values", []))
                        break
                if val not in file_vals:
                    errors.append(
                        f"tag_assignment uses '{val}' for key '{key}' — "
                        f"not in live policy {sorted(live[key])} or file policy {sorted(file_vals)}"
                    )

    # Check 3: masking SQL has basic syntactic validity
    sql_path = tfvars_path.parent / "masking_functions.sql"
    fgac_policies = cfg.get("fgac_policies", []) or []
    if sql_path.exists():
        sql_text = sql_path.read_text()
        # If FGAC policies exist but SQL has no functions, the output is incomplete
        sql_fn_count = len(re.findall(r'CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION', sql_text, re.IGNORECASE))
        if fgac_policies and sql_fn_count == 0:
            errors.append(
                f"fgac_policies reference functions but masking_functions.sql has "
                f"0 CREATE FUNCTION statements — SQL output is incomplete."
            )
        # Check for common LLM SQL errors
        if sql_text.strip():
            # Unmatched CASE/END
            case_count = len(re.findall(r'\bCASE\b', sql_text, re.IGNORECASE))
            end_count = len(re.findall(r'\bEND\b', sql_text, re.IGNORECASE))
            # Each CREATE FUNCTION has an END too, so allow some slack
            create_count = len(re.findall(r'CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION', sql_text, re.IGNORECASE))
            if case_count > 0 and end_count < case_count:
                errors.append(
                    f"masking_functions.sql has {case_count} CASE but only {end_count} END — "
                    f"likely incomplete or malformed SQL"
                )
            # Check each function has RETURNS
            functions = re.findall(r'CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+\S+\s*\([^)]*\)', sql_text, re.IGNORECASE)
            returns = re.findall(r'\bRETURNS\b', sql_text, re.IGNORECASE)
            if len(functions) > 0 and len(returns) < len(functions):
                errors.append(
                    f"masking_functions.sql has {len(functions)} function(s) but only "
                    f"{len(returns)} RETURNS clause(s) — likely malformed function definition"
                )

    # Check 3b: HCL contains '...' ellipsis placeholder (LLM laziness)
    # The LLM sometimes outputs '...' instead of generating full content.
    hcl_text = tfvars_path.read_text()
    ellipsis_lines = [
        i + 1 for i, line in enumerate(hcl_text.split("\n"))
        if re.match(r"^\s*\.{3}\s*$", line)  # line is just "..."
        or re.search(r'=\s*"[^"]*\.\.\.[^"]*"', line)  # value contains "..."
    ]
    if ellipsis_lines:
        errors.append(
            f"Generated HCL contains '...' ellipsis placeholder at line(s) {ellipsis_lines[:5]}. "
            f"This is incomplete output — regenerate with full content."
        )

    # Check 4: no forbidden condition functions in FGAC policies
    _forbidden_funcs = ["columnName(", "tableName(", " IN (", " IN("]
    for pol in cfg.get("fgac_policies", []):
        if isinstance(pol, list):
            pol = pol[0] if pol else {}
        condition = pol.get("match_condition", "") or pol.get("when_condition", "")
        if isinstance(condition, list):
            condition = condition[0] if condition else ""
        for forbidden in _forbidden_funcs:
            if forbidden in condition:
                errors.append(
                    f"fgac_policy '{pol.get('name', '?')}' uses unsupported '{forbidden.strip()}' "
                    f"in condition — only hasTagValue() and hasTag() are allowed"
                )
                break

    # Check 5: no non-canonical tag keys / values remain for normalized families
    for tp in cfg.get("tag_policies", []):
        key = tp.get("key", "")
        canonical_key = _canonical_tag_key(key)
        if canonical_key != key:
            errors.append(
                f"tag_policy key '{key}' is non-canonical; expected '{canonical_key}'"
            )
        for value in tp.get("values", []) or []:
            canonical_value = _canonical_tag_value(canonical_key, value)
            if canonical_value != value:
                errors.append(
                    f"tag_policy '{canonical_key}' uses non-canonical value '{value}' "
                    f"(expected '{canonical_value}')"
                )
            elif REGISTRY.is_allowed_value(canonical_key, value) is False:
                allowed_values = sorted(REGISTRY.canonical_values_for_key(canonical_key) or [])
                errors.append(
                    f"tag_policy '{canonical_key}' uses unknown canonical value '{value}' "
                    f"(allowed: {allowed_values})"
                )

    for ta in cfg.get("tag_assignments", []):
        key = ta.get("tag_key", "")
        value = ta.get("tag_value", "")
        canonical_key = _canonical_tag_key(key)
        canonical_value = _canonical_tag_value(canonical_key, value)
        if canonical_key != key:
            errors.append(
                f"tag_assignment key '{key}' is non-canonical; expected '{canonical_key}'"
            )
        if canonical_value != value:
            errors.append(
                f"tag_assignment '{key}={value}' is non-canonical; "
                f"expected '{canonical_key}={canonical_value}'"
            )
        elif REGISTRY.is_allowed_value(canonical_key, value) is False:
            allowed_values = sorted(REGISTRY.canonical_values_for_key(canonical_key) or [])
            errors.append(
                f"tag_assignment '{canonical_key}={value}' uses unknown canonical value "
                f"(allowed: {allowed_values})"
            )

    for pol in cfg.get("fgac_policies", []):
        if isinstance(pol, list):
            pol = pol[0] if pol else {}
        condition = " ".join(
            str(pol.get(field, "") or "")
            for field in ("match_condition", "when_condition")
        )
        for key, value in re.findall(
            r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)",
            condition,
        ):
            canonical_key = _canonical_tag_key(key)
            canonical_value = _canonical_tag_value(canonical_key, value)
            if canonical_key != key or canonical_value != value:
                errors.append(
                    f"fgac_policy '{pol.get('name', '?')}' uses non-canonical "
                    f"hasTagValue('{key}', '{value}')"
                )
            elif REGISTRY.is_allowed_value(canonical_key, value) is False:
                allowed_values = sorted(REGISTRY.canonical_values_for_key(canonical_key) or [])
                errors.append(
                    f"fgac_policy '{pol.get('name', '?')}' uses unknown canonical "
                    f"hasTagValue('{canonical_key}', '{value}') (allowed: {allowed_values})"
                )
        for key in re.findall(r"hasTag\(\s*'([^']+)'\s*\)", condition):
            canonical_key = _canonical_tag_key(key)
            if canonical_key != key:
                errors.append(
                    f"fgac_policy '{pol.get('name', '?')}' uses non-canonical "
                    f"hasTag('{key}')"
                )

    # Check 6: all input catalogs are represented in tag_assignments
    # When DDL spans multiple catalogs, the LLM sometimes "forgets" one.
    uc_tables = list(auth_cfg.get("uc_tables") or [])
    # Also collect tables from genie_spaces[].uc_tables
    for sp in auth_cfg.get("genie_spaces", []) or []:
        if isinstance(sp, dict):
            sp_tables = sp.get("uc_tables", []) or []
            uc_tables = list(uc_tables) + list(sp_tables)
    if isinstance(uc_tables, list) and len(uc_tables) > 0:
        # Extract unique catalogs from input table refs
        input_catalogs = set()
        for ref in uc_tables:
            if isinstance(ref, str):
                parts = ref.split(".")
                if len(parts) >= 3:
                    input_catalogs.add(parts[0])

        if len(input_catalogs) > 1:
            # Check which catalogs have tag_assignments
            covered_catalogs = set()
            for ta in cfg.get("tag_assignments", []):
                entity = ta.get("entity_name", "")
                if isinstance(entity, str):
                    parts = entity.split(".")
                    if len(parts) >= 3:
                        covered_catalogs.add(parts[0])

            missing = input_catalogs - covered_catalogs
            if missing:
                errors.append(
                    f"tag_assignments missing for catalog(s): {sorted(missing)}. "
                    f"Input had {sorted(input_catalogs)} but output only covers {sorted(covered_catalogs)}. "
                    f"Generate tag_assignments for ALL catalogs."
                )

    return errors, warnings


def main():
    args = _build_arg_parser().parse_args()

    auth_file = _check_auth_file(args)

    # ── Delta mode: incremental schema-drift classification ─────────────
    if args.delta:
        _run_delta_generate(args)
        return

    ddl_dir, out_dir, auth_cfg, deterministic_mode = _load_generate_config(args, auth_file)

    countries, industries = _resolve_overlays(args, auth_cfg)

    (target_space_cfg, space_key, out_dir, env_file, groups_source, persist_cli_groups,
     champion_flow) = _resolve_space_target(args, auth_cfg, auth_file, out_dir)

    group_names = _resolve_group_names(args, auth_cfg, env_file, groups_source, persist_cli_groups)

    discovered = _discover_genie_spaces(args, auth_cfg, auth_file, out_dir, target_space_cfg)
    if discovered is None:
        return 1
    (footprint_entries, all_space_tables, api_genie_configs, genie_config_sources,
     reviewed_genie_names, genie_space_id_to_name) = discovered

    agent_footprint, table_refs, ddl_text, catalog, schema, catalog_schemas = _load_table_ddl(
        args, auth_cfg, auth_file, ddl_dir, out_dir, footprint_entries, all_space_tables,
    )

    # group_names + consume/create mode were resolved (and preflighted) above,
    # before any table fetch, so the default path can never silently invent.

    prompt, overlay_detection_comments = _build_generation_prompt(
        args, auth_cfg, target_space_cfg, ddl_text, catalog_schemas, group_names,
        countries, industries, deterministic_mode,
    )

    classification_source, deterministic_model = _resolve_classification(
        args, auth_cfg, table_refs, ddl_text, deterministic_mode,
    )

    reviewed_rules, prior_function_names = _load_reviewed_rules(args, deterministic_mode)

    all_cs = catalog_schemas if catalog_schemas else [(catalog, schema)] if catalog and schema else []

    if deterministic_mode:
        out_dir.mkdir(parents=True, exist_ok=True)
        tfvars_path, sql_path = write_deterministic_draft(
            out_dir, auth_cfg, mode=args.mode, group_names=group_names or [],
            catalog_schemas=all_cs, api_genie_configs=api_genie_configs,
            genie_config_sources=genie_config_sources,
            reviewed_genie_names=reviewed_genie_names,
            genie_space_id_to_name=genie_space_id_to_name,
            bootstrap_spaces=target_space_cfg is None and not args.space,
        )
        hcl_block = tfvars_path.read_text()
        sql_block = sql_path.read_text() if args.mode != "genie" and sql_path.exists() else None
        response_path = None
    else:
        hcl_block, sql_block, sql_path, tfvars_path, response_path = _draft_with_model(
            args, auth_cfg, prompt, out_dir, all_cs, deterministic_mode,
            champion_flow=champion_flow, countries=countries, industries=industries,
            catalog_schemas=catalog_schemas, classification_source=classification_source,
            agent_footprint=agent_footprint, target_space_cfg=target_space_cfg, space_key=space_key,
            api_genie_configs=api_genie_configs, genie_config_sources=genie_config_sources,
            reviewed_genie_names=reviewed_genie_names, genie_space_id_to_name=genie_space_id_to_name,
            overlay_detection_comments=overlay_detection_comments,
        )

    # In per-space mode, validate the assembled generated/ dir (what apply uses),
    # not the per-space subdirectory.
    validation_dir = out_dir.parent.parent if (target_space_cfg is not None and space_key) else out_dir

    _restore_reviewed_rules(
        args, validation_dir, reviewed_rules, prior_function_names, hcl_block, sql_block,
        ddl_text, deterministic_mode,
    )

    # Deterministic governance is computed only from class.* tags, column types
    # and reviewed config: every column mask and treatment fact is replaced.
    if deterministic_model is not None:
        _write_deterministic_governance(validation_dir, deterministic_model, ddl_text)

    _validate_and_promote(
        args, validation_dir, hcl_block, sql_block, sql_path, tfvars_path, response_path,
        countries, industries, target_space_cfg, space_key, deterministic_mode,
    )

    _print_done(args, auth_cfg, out_dir, hcl_block, sql_block, space_key, champion_flow, deterministic_mode)


def _build_arg_parser() -> argparse.ArgumentParser:
    """The generate_abac.py command line."""
    parser = argparse.ArgumentParser(
        description="Generate ABAC configuration from table DDL using AI",
        epilog=(
            "Examples:\n"
            "  python generate_abac.py                       # reads uc_tables from env.auto.tfvars\n"
            "  python generate_abac.py --tables 'prod.sales.*'  # CLI override\n"
            "  python generate_abac.py --promote              # generate + validate + split into account + env data_access + workspace\n"
            "  python generate_abac.py --dry-run              # print prompt without calling LLM\n"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--tables", nargs="+", metavar="CATALOG.SCHEMA.TABLE",
        help="Fully-qualified table refs to fetch from Databricks "
             "(overrides uc_tables in env.auto.tfvars). "
             "E.g. prod.sales.customers or prod.sales.* for all tables in a schema",
    )
    parser.add_argument(
        "--footprint", nargs="+", metavar="CATALOG.SCHEMA.TABLE[.COLUMN]",
        help="Declared reachable footprint for a not-yet-created Genie agent. "
             "Accepts table or column FQNs and overrides declared_footprint/uc_tables.",
    )
    parser.add_argument("--catalog", help="Catalog for masking UDFs (auto-derived from first uc_tables entry if omitted)")
    parser.add_argument("--schema", help="Schema for masking UDFs (auto-derived from first uc_tables entry if omitted)")
    parser.add_argument(
        "--auth-file",
        default=str(DEFAULT_AUTH_FILE),
        help="Path to auth tfvars file (default: auth.auto.tfvars)",
    )
    add_model_arguments(parser)
    parser.add_argument(
        "--ddl-dir",
        default="ddl",
        help="Directory containing .sql DDL files (default: ./ddl/)",
    )
    parser.add_argument(
        "--out-dir",
        default="generated",
        help="Output directory for generated files (default: ./generated/)",
    )
    parser.add_argument("--max-retries", type=int, default=3, help="Max LLM call attempts with exponential backoff (default: 3)")
    parser.add_argument("--skip-validation", action="store_true", help="Skip running validate_abac.py")
    parser.add_argument("--promote", action="store_true",
        help="Auto-split validated output into account + env data_access + workspace configs")
    parser.add_argument("--dry-run", action="store_true", help="Build the prompt and print it without calling the LLM")
    parser.add_argument(
        "--allow-rule-changes",
        action="store_true",
        help=(
            "Accept the model's changes to rules already in the reviewed draft "
            "(generated/). Without it, a re-run keeps every existing rule exactly "
            "as reviewed and only adds rules for newly uncovered tags or columns."
        ),
    )
    parser.add_argument(
        "--allow-llm-sensitivity",
        action="store_true",
        help=(
            "Explicitly allow LLM/DDL sensitivity inference when native "
            "classification is enabled but unreadable or empty. Without this "
            "opt-out, enabled native classification is fail-closed."
        ),
    )
    # --groups (consume) and --create-groups (invent) are mutually exclusive:
    # you either point GenieRails at existing IdP-synced groups OR opt into
    # minting new ones — never both (that would aim the create path at an
    # IdP-owned group, i.e. mixed ownership). argparse rejects the combination.
    group_mode = parser.add_mutually_exclusive_group()
    group_mode.add_argument(
        "--groups",
        help="Comma-separated existing group names to consume, one per access tier "
             "(the group->tier mapping). When set, the LLM uses these exact IdP-synced "
             "names instead of inventing new ones. This is the primary, expected input "
             "for the default consume path (e.g. --groups 'Finance_Analyst,Clinical_Staff'). "
             "Mutually exclusive with --create-groups.",
    )
    group_mode.add_argument(
        "--create-groups",
        action="store_true",
        help="OPT-IN (demo/greenfield only): let the LLM invent access-tier group names "
             "and have the account layer CREATE them (set manage_groups = true in "
             "envs/account/env.auto.tfvars). Off by default — GenieRails consumes existing "
             "IdP-synced groups and does not mint them. Mutually exclusive with --groups.",
    )
    parser.add_argument(
        "--space",
        metavar="SPACE_NAME",
        help="Name of a single Genie agent to (re)generate. "
             "Fetches only that space's tables, instructs the LLM to skip groups and "
             "tag_policies (shared state), and writes output to generated/spaces/<key>/. "
             "Existing groups are auto-loaded from envs/account/abac.auto.tfvars. "
             "After writing, the assembled generated/abac.auto.tfvars is patched with "
             "the new space's content — other spaces are untouched. "
             "Example: make generate SPACE=\"Finance Analytics\"",
    )
    parser.add_argument(
        "--delta",
        action="store_true",
        help=(
            "Incremental schema-drift mode: detect new untagged columns and stale "
            "tag_assignments, classify new columns using the LLM (constrained to "
            "existing governed keys/values), and merge into data_access/abac.auto.tfvars. "
            "No full regeneration — existing config is untouched. "
            "Example: make generate-delta ENV=prod"
        ),
    )
    parser.add_argument(
        "--country",
        metavar="CODE",
        help="Comma-separated region codes for country-specific identifier awareness "
             "(e.g. ANZ, IN, SEA). Injects masking patterns and regulatory context for "
             "the specified regions into the LLM prompt. Overrides the 'country' field "
             "in env.auto.tfvars if both are set. See shared/countries/ for available overlays.",
    )
    parser.add_argument(
        "--industry",
        metavar="CODE",
        help="Comma-separated industry codes for industry-specific identifier awareness "
             "(e.g. financial_services, healthcare, retail). Injects masking patterns, "
             "group templates, and regulatory context into the LLM prompt. Overrides the "
             "'industry' field in env.auto.tfvars if both are set. "
             "See shared/industries/ for available overlays.",
    )
    parser.add_argument(
        "--mode",
        choices=["full", "governance", "genie"],
        default="full",
        help=(
            "Generation mode for self-service Genie deployments (default: full). "
            "governance — generate ABAC only (groups, tag policies, tag assignments, "
            "FGAC policies, masking functions); genie_space_configs is suppressed. "
            "Use this for the central Data Governance team. "
            "genie — generate Genie agent configs only (instructions, benchmarks, "
            "SQL measures/filters/expressions, join specs); all ABAC output and SQL "
            "masking functions are suppressed. Existing groups are auto-loaded. "
            "Use this for BU teams that consume pre-existing governance. "
            "full — generate everything (default, backward-compatible). "
            "Example: make generate MODE=governance  (governance team) "
            "         make generate MODE=genie       (BU team)"
        ),
    )
    return parser


def _check_auth_file(args) -> Path:
    """Refuse a promoted env or an unusable auth file; return the auth file path."""
    # The same refusal as make generate, before any write or live call (also when
    # main() is called without running the module as a script).
    _refuse_promoted_env(args.auth_file)

    auth_file = Path(args.auth_file)
    from scripts.auth_configured import AuthStatus, auth_status
    auth_state = auth_status(auth_file)
    if auth_state is AuthStatus.MALFORMED:
        print(f"ERROR: {auth_file} is not valid HCL", file=sys.stderr)
        sys.exit(1)
    if auth_state is AuthStatus.UNREADABLE:
        print(f"ERROR: {auth_file} can't be read", file=sys.stderr)
        sys.exit(1)
    if auth_state is AuthStatus.INCOMPLETE:
        print(
            f"ERROR: fill in {auth_file} (workspace host, client ID, and client secret) before running generate",
            file=sys.stderr,
        )
        sys.exit(1)
    return auth_file


def _run_delta_generate(args) -> None:
    """generate --delta: refused in a deterministic env, else the incremental drift run."""
    # Decision 5: the delta path drafts with a model, so a deterministic
    # env refuses it before any SDK call, model call or write.
    from scripts.sticky_governance import GovernedTablesError, deterministic
    try:
        delta_deterministic = deterministic(Path(args.auth_file).parent, require_env=True)
    except GovernedTablesError as exc:
        print(f"ERROR: generate --delta: {exc}", file=sys.stderr)
        sys.exit(2)
    if delta_deterministic:
        print("ERROR: generate --delta (make generate-delta) drafts tag assignments with a model, "
              "and a deterministic env never calls one (governance_mode = \"deterministic\"). "
              "Run make generate, which recomputes the whole governed set from class.* tags, or "
              "make derive-assignments to refresh only the tags.", file=sys.stderr)
        sys.exit(2)
    try:
        _run_delta_mode(Path(args.auth_file))
    except Exception as exc:
        print(f"ERROR: generate --delta could not complete: {exc}", file=sys.stderr)
        sys.exit(2)


def _load_generate_config(args, auth_file: Path):
    """Print the banner, load auth + env config and check what a deterministic env refuses.

    Returns (ddl_dir, out_dir, auth_cfg, deterministic_mode).
    """
    ddl_dir = Path(args.ddl_dir).resolve()
    out_dir = Path(args.out_dir).resolve()
    print("=" * 60)
    print("  ABAC Configuration Generator")
    if args.space:
        print(f"  Mode: per-space — '{args.space}'")
    elif args.mode != "full":
        mode_labels = {
            "governance": "governance — ABAC only (no genie_space_configs)",
            "genie":      "genie — Genie configs only (no ABAC, no masking SQL)",
        }
        print(f"  Mode: {mode_labels.get(args.mode, args.mode)}")
    print("=" * 60)

    try:
        auth_cfg = load_auth_config(
            auth_file, strict_env=not args.tables and not args.dry_run,
            allow_access_tier_placeholders=bool(args.groups or args.create_groups),
        )
    except ValueError as e:
        print(f"ERROR: {e}")
        sys.exit(1)

    # Design decision 5: a deterministic env's governance comes from class.*
    # tags and the mask library, its Genie config from the Genie API import, so
    # generate never calls a model and needs no model endpoint.
    deterministic_mode = auth_cfg.get("governance_mode", "deterministic") == "deterministic"
    if deterministic_mode:
        from deployer_identity import validation_errors as deployer_identity_errors
        from deterministic_governance import genie_acl_group_errors
        deployer_errors = deployer_identity_errors(auth_cfg)
        if deployer_errors:
            print(f"ERROR: {deployer_errors[0]} in env.auto.tfvars")
            sys.exit(1)
        acl_errors = genie_acl_group_errors(auth_cfg)
        if acl_errors:
            # load_auth_config appends agent-file entries after inline
            # genie_spaces. Attribute the first failing entry by that position,
            # never by a name prefix ("Payments" and "Payments Agent" may both
            # exist); global ACL settings belong to env.auto.tfvars.
            import hcl2
            from agent_files import load_all
            source = "env.auto.tfvars"
            error = acl_errors[0]
            spaces = auth_cfg.get("genie_spaces")
            agents = [agent for agent in load_all(auth_file.parent) if not agent["delete"]]
            with (auth_file.parent / "env.auto.tfvars").open() as handle:
                raw_inline = hcl2.load(handle).get("genie_spaces") or []
            # with_agents leaves the raw list untouched when there are no
            # agent files. With agent files, merged_config drops non-dict
            # inline entries before appending agents. Mirror that exact list.
            inline = (
                ([space for space in raw_inline if isinstance(space, dict)] if agents else raw_inline)
                if isinstance(raw_inline, list) else []
            )
            global_errors = genie_acl_group_errors({
                "require_acl_groups": auth_cfg.get("require_acl_groups", False),
                "genie_spaces": [] if isinstance(spaces, list) else spaces,
            })
            if not global_errors and isinstance(spaces, list):
                require_acls = auth_cfg.get("require_acl_groups", False)
                for index, space in enumerate(spaces):
                    entry_errors = genie_acl_group_errors({
                        "require_acl_groups": require_acls,
                        "genie_spaces": [space],
                    })
                    if not entry_errors:
                        continue
                    if index >= len(inline):
                        agent_index = index - len(inline)
                        if agent_index < len(agents):
                            source = f"agents/{agents[agent_index]['name']}.auto.tfvars"
                    break
            print(f"ERROR: {error} in {source}")
            sys.exit(1)
    if deterministic_mode and args.mode != "genie" and (args.space or args.tables):
        print("ERROR: deterministic governance derives the whole governed set at once; run "
              "make generate without SPACE or tables, or make derive-assignments")
        sys.exit(1)
    if deterministic_mode and args.create_groups:
        print("ERROR: deterministic governance consumes the existing groups in "
              f"{ACCESS_TIER_GROUPS_SETTING}; --create-groups needs a model to invent them")
        sys.exit(1)
    return ddl_dir, out_dir, auth_cfg, deterministic_mode


def _resolve_overlays(args, auth_cfg: dict):
    """The country and industry overlay codes (CLI over env config); returns (countries, industries)."""
    # ── Country/region overlay: resolve from CLI --country or env config ─────
    # Priority: CLI --country > env.auto.tfvars country field > empty (global)
    country_raw = args.country or auth_cfg.get("country", "")
    countries: list[str] | None = None
    if country_raw:
        countries = [c.strip().upper() for c in country_raw.split(",") if c.strip()]
        if countries:
            print(f"  Country: {', '.join(countries)}")
        else:
            countries = None

    # ── Industry overlay: resolve from CLI --industry or env config ──────────
    # Priority: CLI --industry > env.auto.tfvars industry field > empty (global)
    industry_raw = args.industry or auth_cfg.get("industry", "")
    industries: list[str] | None = None
    if industry_raw:
        industries = [i.strip().lower() for i in industry_raw.split(",") if i.strip()]
        if industries:
            print(f"  Industry: {', '.join(industries)}")
        else:
            industries = None
    return countries, industries


def _resolve_space_target(args, auth_cfg: dict, auth_file: Path, out_dir: Path):
    """Resolve --space and where the group->tier mapping comes from.

    May set args.groups. Returns (target_space_cfg, space_key, out_dir, env_file,
    groups_source, persist_cli_groups, champion_flow); out_dir is the per-space
    directory in --space mode.
    """
    # ── Per-space mode: resolve the target space and redirect out_dir ────────
    # When --space is given, we only generate config for that one space.
    # The output goes to generated/spaces/<key>/ instead of generated/, and
    # after writing we merge the new content back into generated/abac.auto.tfvars.
    target_space_cfg: dict | None = None
    space_key: str = ""
    # ── Consumed group->tier mapping, in every mode ──────────────────────────
    # Precedence: explicit --groups > persisted access_tier_groups in
    # env.auto.tfvars > account-config auto-load (per-space / genie only, below)
    # > the consume-by-default error. The first explicit --groups is saved to
    # the setting; a differing --groups never rewrites an existing order.
    env_file = auth_file.parent / "env.auto.tfvars"
    try:
        persisted_groups = persisted_access_tier_groups(auth_cfg, env_file)
    except ValueError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
    groups_source = "--groups CLI"
    persist_cli_groups = False
    if args.create_groups:
        if persisted_groups:
            print(f"  NOTE: ignoring {ACCESS_TIER_GROUPS_SETTING} "
                  "(--create-groups invents its own groups).")
    elif args.groups:
        cli_groups = parse_groups_arg(args.groups)
        if not persisted_groups:
            persist_cli_groups = bool(cli_groups)
        elif cli_groups != persisted_groups:
            print(
                f"  WARNING: --groups ({', '.join(cli_groups)}) differs from "
                f"{ACCESS_TIER_GROUPS_SETTING} ({', '.join(persisted_groups)}) in "
                f"{_env_display_path(env_file)}; using --groups for this run only.\n"
                f"    To change the saved tiers, edit {ACCESS_TIER_GROUPS_SETTING} "
                "there (most to least privileged), then drop --groups."
            )
    elif persisted_groups:
        args.groups = ",".join(persisted_groups)
        groups_source = f"{ACCESS_TIER_GROUPS_SETTING} in {_env_display_path(env_file)}"
    # Walkthrough advice only behind the explicit template/promote marker;
    # access_tier_groups alone is a general setting, not a discriminator.
    champion_flow = follows_walkthrough(env_file)
    if not args.space:
        # Fail on per-agent folder conflicts before any model call, not after.
        try:
            resolve_space_folders(
                auth_cfg.get("genie_spaces", []) or [],
                load_genie_space_id_to_name(Path(args.out_dir) / "abac.auto.tfvars"),
                Path(args.out_dir) / "spaces",
            )
        except SpaceFolderError as e:
            print(f"ERROR: {e}")
            sys.exit(1)

    if args.space:
        genie_spaces_cfg_all = auth_cfg.get("genie_spaces", [])
        assembled_id_to_name = load_genie_space_id_to_name(Path(args.out_dir) / "abac.auto.tfvars")
        for sp in genie_spaces_cfg_all:
            # Match the configured name, the raw ID, or an imported agent's
            # title (the key bootstrap_per_space_dirs used for its folder).
            candidates = {sp.get("name") or "", sp.get("genie_space_id") or "",
                          canonical_space_name(sp, assembled_id_to_name)} - {""}
            if any(c == args.space or sanitize_space_key(c) == sanitize_space_key(args.space)
                   for c in candidates):
                target_space_cfg = sp
                break

        if target_space_cfg is None:
            print(f"ERROR: No Genie agent named '{args.space}' found in env.auto.tfvars.")
            print("  Available spaces:")
            for sp in genie_spaces_cfg_all:
                print(f"    - {canonical_space_name(sp, assembled_id_to_name) or '(unnamed)'}")
            sys.exit(1)

        # Same folder choice as the full-generation bootstrap.
        try:
            space_folders, _notes = resolve_space_folders(
                genie_spaces_cfg_all, assembled_id_to_name, Path(args.out_dir) / "spaces"
            )
        except SpaceFolderError as e:
            print(f"ERROR: {e}")
            sys.exit(1)
        target_name = canonical_space_name(target_space_cfg, assembled_id_to_name)
        space_key = next(
            (f.key for f in space_folders if f.name == target_name),
            sanitize_space_key(target_name or args.space),
        )
        # Redirect output to the per-space directory
        base_out_dir = Path(args.out_dir)
        out_dir = base_out_dir / "spaces" / space_key
        print(f"  Space key:  {space_key}")
        print(f"  Out dir:    {out_dir}")

        # Auto-load existing groups from the account config so the LLM reuses
        # them (consume path only — never in the opt-in --create-groups path).
        if not args.groups and not args.create_groups:
            existing_groups = load_groups_from_account_config()
            if existing_groups:
                args.groups = ",".join(existing_groups)
                groups_source = "auto-loaded from account config"

    # In genie mode, also auto-load groups from account config so the LLM knows
    # which pre-existing groups are available for space ACLs (consume path only).
    #
    # Full and governance runs deliberately do NOT auto-load: they author the
    # tier policies, and envs/account/abac.auto.tfvars is their own promoted
    # output (merged across every env that promotes into the account), not a
    # user-declared, ordered tier list. Consuming it would silently freeze
    # whatever groups/order a previous run produced. The error below shows
    # those groups as a paste-ready access_tier_groups line instead.
    if args.mode == "genie" and not args.space and not args.groups and not args.create_groups:
        existing_groups = load_groups_from_account_config()
        if existing_groups:
            args.groups = ",".join(existing_groups)
            groups_source = "auto-loaded from account config"
            print(f"  Auto-loaded {len(existing_groups)} group(s) from account config (genie mode)")
    return target_space_cfg, space_key, out_dir, env_file, groups_source, persist_cli_groups, champion_flow


def _resolve_group_names(args, auth_cfg: dict, env_file: Path, groups_source: str, persist_cli_groups: bool):
    """Consume-by-default group names, preflighted against the account (None with --create-groups)."""
    # ── Resolve group-generation mode (consume-by-default) ───────────────────
    # Done BEFORE any table fetch / LLM call so the default path can never
    # silently invent groups. Two modes:
    #   consume (DEFAULT): use the supplied group->tier mapping exactly; the
    #     account layer looks these IdP-synced groups up (does not mint them).
    #   create (--create-groups, opt-in demo/greenfield): the LLM invents names
    #     and the account layer creates them (manage_groups = true).
    group_names: list[str] | None = None
    if args.groups:
        group_names = parse_groups_arg(args.groups)
        print(f"  Groups:   {', '.join(group_names)} ({groups_source})")

    if args.create_groups:
        print("  Group mode: CREATE (opt-in demo/greenfield) — the LLM proposes "
              "access-tier groups and the account layer will mint them; set "
              "manage_groups = true in envs/account.")
    elif not group_names:
        # Consume mode with no mapping: refuse rather than let the LLM invent.
        account_groups = (
            load_groups_from_account_config(announce=False)
            if args.mode in ("full", "governance") and not args.space
            else []
        )
        print(
            "ERROR: consume-by-default requires a group->tier mapping.\n"
            "  GenieRails consumes existing IdP-synced groups by default and will "
            "not invent them.\n"
            "  Fix one of:\n"
            f"    - Set {ACCESS_TIER_GROUPS_SETTING} in {_env_display_path(env_file)} "
            "to the existing group names, one per access tier, most to least "
            "privileged\n"
            f"      (e.g. {ACCESS_TIER_GROUPS_SETTING} = "
            "[\"Finance_Analyst\", \"Clinical_Staff\"]); or\n"
            "    - Pass them once via --groups '<tier1>,<tier2>,...' (saved to "
            f"{ACCESS_TIER_GROUPS_SETTING} for later runs)\n"
            "      (e.g. make generate GENERATE_ARGS='--groups "
            "\"Finance_Analyst,Clinical_Staff\"'); or\n"
            "    - For a demo/greenfield account with no IdP-synced groups, opt in "
            "with --create-groups\n"
            "      (e.g. make generate GENERATE_ARGS='--create-groups') and set "
            "manage_groups = true in envs/account."
        )
        if account_groups:
            print(
                f"  envs/account/abac.auto.tfvars lists {len(account_groups)} group(s) "
                f"from an earlier promote; {args.mode} mode does not auto-load them "
                "(that file is this mode's own output, not a declared tier order).\n"
                "  To adopt them, check the order (most to least privileged) and set:\n"
                f"    {render_access_tier_groups(account_groups)}"
            )
        sys.exit(1)
    else:
        # Consume mode with a mapping: verify every referenced access-tier group
        # already exists as an IdP-synced account group. Runs on ALL consume
        # paths (literal --groups and auto-loaded config names). A missing group
        # fails loudly here instead of producing a grant that matches nobody.
        # Skipped with a note only when account creds are unavailable, so
        # offline / workspace-only generation still works.
        existing = list_account_group_names(auth_cfg)
        preflight_passed = False
        if existing is None:
            print("  NOTE: skipping IdP group preflight — no account credentials "
                  "available; ensure these groups are IdP-synced before apply.")
        else:
            try:
                preflight_consume_groups(group_names, existing, create_groups=False)
            except GroupPreflightError as e:
                print(f"ERROR: {e}")
                sys.exit(1)
            print(f"  IdP preflight: all {len(group_names)} referenced group(s) "
                  "found in the account.")
            preflight_passed = True
        if persist_cli_groups:
            if not preflight_passed:
                print(f"  NOTE: --groups not saved to {ACCESS_TIER_GROUPS_SETTING} — "
                      "the groups couldn't be verified (IdP preflight skipped).")
            elif args.dry_run:
                print(f"  NOTE: dry run — not saving --groups to {ACCESS_TIER_GROUPS_SETTING}.")
            elif not env_file.exists():
                print(f"  NOTE: {_env_display_path(env_file)} not found — "
                      f"--groups not saved to {ACCESS_TIER_GROUPS_SETTING}.")
            else:
                try:
                    persist_access_tier_groups(env_file, group_names)
                except ValueError as e:
                    print(f"  NOTE: --groups not saved: {e}.")
                else:
                    print(f"  Saved --groups to {ACCESS_TIER_GROUPS_SETTING} in "
                          f"{_env_display_path(env_file)}; later runs can omit --groups.")
    return group_names


def _discover_genie_spaces(args, auth_cfg: dict, auth_file: Path, out_dir: Path, target_space_cfg):
    """Read the configured Genie agents' tables and config and persist the discovered tables.

    Merges the discovered tables into auth_cfg["uc_tables"]. Returns None when main()
    must return 1, else (footprint_entries, all_space_tables, api_genie_configs,
    genie_config_sources, reviewed_genie_names, genie_space_id_to_name).
    """
    # ── Auto-discover the canonical reachable footprint ─────────────────────
    # For spaces where genie_space_id is set but uc_tables is empty, query the
    # Genie agent API to learn what tables and config that space contains.
    # The existing space's genie_space_configs is parsed verbatim from the API
    # (no LLM involvement) and injected into the generated abac.auto.tfvars
    # after the LLM runs, replacing whatever the LLM generated for that space.
    api_genie_configs: dict[str, dict] = {}  # space_name -> config parsed from API
    genie_config_sources: dict[str, str] = {}  # space_name -> see genie_config_summary
    # Spaces whose reviewed generated/ entry has the same genie_space_id; only
    # these keep reviewed benchmarks/snippets.
    reviewed_genie_names: set[str] = set()
    footprint_entries: list = list(auth_cfg.get("declared_footprint", []) or [])
    preserved_discovery: list[str] = []
    all_space_tables: list[str] = []
    discovered_table_agents: dict[str, list[str]] = {}
    genie_space_id_to_name: dict[str, str] = {}

    if not args.tables:
        genie_spaces_cfg = auth_cfg.get("genie_spaces", [])
        discovery_incomplete = False
        preserve_existing_discovery = bool(args.footprint)
        # In per-space mode, restrict scanning to only the target space
        if target_space_cfg is not None:
            genie_spaces_cfg = [target_space_cfg]
        if genie_spaces_cfg:
            discovered_from_api: list[str] = []
            # A captured agent's config and tables are in git
            # (agents/<agent>.space.json); its live config is never imported
            # into generated/, so agent content stays out of governance files.
            from agent_files import capture_path, load_all
            agents_by_id = {}
            for agent in load_all(auth_file.parent):
                agent_id = agent["genie_space_id"]
                if not agent_id:
                    continue
                if agent_id in agents_by_id:
                    print(
                        f"ERROR: Agent files {agents_by_id[agent_id]['name']!r} and "
                        f"{agent['name']!r} share genie_space_id {agent_id!r}. "
                        "Each agent file must identify a distinct Genie agent."
                    )
                    return None
                agents_by_id[agent_id] = agent

            def add_genie_config(name: str, config: dict, source: str = "api") -> None:
                if name in api_genie_configs:
                    print(
                        "ERROR: Multiple Genie spaces resolve to the same canonical "
                        f"name {name!r}. Set distinct names."
                    )
                    sys.exit(1)
                api_genie_configs[name] = config
                genie_config_sources[name] = source

            reviewed_genie: tuple[dict, dict] | None = None

            def reviewed_genie_config(name: str) -> tuple[dict | None, list[str]]:
                """The reviewed entry for ``name`` and the IDs generated/ binds it to."""
                nonlocal reviewed_genie
                if reviewed_genie is None:
                    reviewed_genie = ({}, {})
                    reviewed_path = out_dir / "abac.auto.tfvars"
                    if reviewed_path.is_file():
                        import hcl2
                        try:
                            parsed = hcl2.loads(reviewed_path.read_text())
                        except Exception:
                            parsed = {}
                        loaded = []
                        for key in ("genie_space_configs", "genie_space_id_to_name"):
                            value = parsed.get(key) or {}
                            if isinstance(value, list):
                                value = value[0] if value else {}
                            loaded.append(value if isinstance(value, dict) else {})
                        reviewed_genie = (loaded[0], loaded[1])
                configs, id_to_name = reviewed_genie
                entry = configs.get(name)
                bound_ids = sorted(i for i, n in id_to_name.items() if n == name)
                return (entry if isinstance(entry, dict) else None), bound_ids

            for space in genie_spaces_cfg:
                space_tables = space.get("uc_tables") or []
                space_declared = space.get("declared_footprint") or []
                footprint_entries.extend(space_declared or space_tables)
                space_id = space.get("genie_space_id") or ""
                space_name = space.get("name") or space_id
                agent_name = space_name
                exposed_tables = list(space_tables)
                file_agent = agents_by_id.get(space_id)
                captured_agent = (
                    file_agent
                    if file_agent is not None
                    and capture_path(auth_file.parent, file_agent["name"]).is_file()
                    else None
                )

                if space_id and captured_agent is None:
                    # Always query the API for existing spaces to get config.
                    # Tables are also discovered here if uc_tables is not set.
                    # When uc_tables IS set, use quick_check_only to skip long
                    # retries — serialized_space is optional in that case.
                    if not space_tables:
                        print(f"\n  Genie agent '{space_name}' has no uc_tables — querying API...")
                    else:
                        print(f"\n  Querying existing Genie agent '{space_name}' for config...")

                    tables, genie_cfg, api_title, discovery_ok = fetch_tables_from_genie_space(
                        space_id, auth_cfg, quick_check_only=bool(space_tables)
                    )
                    if not discovery_ok:
                        discovery_incomplete = True
                        if not space_tables:
                            print(
                                f"ERROR: Could not read Genie agent {space_name!r} "
                                f"(genie_space_id={space_id!r}). Check genie_space_id and "
                                "Databricks authentication, then retry."
                            )
                            return None

                    # Use the API title as the canonical name if no name was given
                    effective_name = space_name if space_name != space_id else (api_title or space_id)
                    if not discovery_ok and effective_name == space_id:
                        print(
                            f"  WARNING: Genie API lookup failed for {space_id!r}; "
                            "using the raw workspace-specific ID as its temporary canonical "
                            "name. Re-run generate when the API is reachable before promoting."
                        )
                    agent_name = effective_name
                    genie_space_id_to_name[space_id] = effective_name

                    if not space_tables:
                        exposed_tables = list(tables)
                        all_space_tables.extend(tables)
                        discovered_from_api.extend(tables)
                        footprint_entries.extend(tables)
                    else:
                        all_space_tables.extend(space_tables)

                    # File-defined agent content belongs only in agents/*.space.json.
                    # An empty entry suppresses both API and model content in generated/.
                    if file_agent is not None:
                        add_genie_config(effective_name, {}, "placeholder")
                    elif genie_cfg:
                        add_genie_config(effective_name, genie_cfg)
                        reviewed_entry, bound_ids = reviewed_genie_config(effective_name)
                        if space_id in bound_ids:
                            reviewed_genie_names.add(effective_name)
                        elif reviewed_entry and any(
                            field in reviewed_entry for field in _REVIEWED_GENIE_FIELDS
                        ):
                            old = ", ".join(repr(i) for i in bound_ids) or "no genie_space_id"
                            print(
                                f"  WARNING: the reviewed benchmarks/snippets for agent "
                                f"{effective_name!r} in generated/ belong to {old}, not "
                                f"genie_space_id={space_id!r}; not keeping them."
                            )
                    else:
                        # A failed or empty fetch keeps the reviewed config, so neither
                        # {} nor (legacy) the model's draft replaces it, but only when
                        # generated/ binds that config to this genie_space_id.
                        reviewed_entry, bound_ids = reviewed_genie_config(effective_name)
                        if reviewed_entry is not None and space_id in bound_ids:
                            reviewed_genie_names.add(effective_name)
                            add_genie_config(
                                effective_name, reviewed_entry,
                                "reviewed" if reviewed_entry else "unread",
                            )
                            print(
                                f"  WARNING: Genie API returned no config for agent "
                                f"{effective_name!r} (genie_space_id={space_id!r}); "
                                + ("kept its reviewed genie_space_configs from generated/. "
                                   if reviewed_entry else
                                   "its genie_space_configs entry stays empty. ")
                                + "If this repeats, check that the space still exists and "
                                "that the deployer can read it, then re-run make generate."
                            )
                        elif reviewed_entry is not None:
                            # The reviewed config belongs to another space (the ID
                            # changed, or a same-name agent replaced it). An empty
                            # entry is pushed nowhere; a model draft would be.
                            add_genie_config(effective_name, {}, "unread")
                            old = ", ".join(repr(i) for i in bound_ids) or "no genie_space_id"
                            print(
                                f"  WARNING: Genie API returned no config for agent "
                                f"{effective_name!r} (genie_space_id={space_id!r}), and its "
                                f"reviewed genie_space_configs in generated/ belongs to {old}; "
                                "not reusing it. Wrote an empty entry (make apply pushes "
                                "nothing for it). Check that the space exists and the "
                                "deployer can read it, then re-run make generate."
                            )
                else:
                    # Captured agents are deliberately not read from the API.
                    # Only their canonical identity is written to generated/;
                    # their content remains exclusively in agents/*.space.json.
                    if space_id:
                        genie_space_id_to_name[space_id] = space_name
                    if captured_agent is not None:
                        add_genie_config(space_name, {}, "placeholder")
                    all_space_tables.extend(space_tables)

                for table in exposed_tables:
                    if agent_name:
                        owners = discovered_table_agents.setdefault(table, [])
                        if agent_name not in owners:
                            owners.append(agent_name)

            # An explicit CLI footprint bounds what is scanned on this run; it
            # does not prove that previously discovered, still-granted tables
            # disappeared. Preserve them and put them back into the masking
            # footprint just as for an incomplete API discovery.
            preserve_existing_discovery = discovery_incomplete or preserve_existing_discovery

            if discovered_from_api:
                print(
                    "\n  Auto-discovered tables from existing Genie agent(s):\n"
                    + "".join(f"    - {t}\n" for t in discovered_from_api)
                    + "\n  Persisted for automatic UC grants, classification, and masking scope."
                )

        if preserve_existing_discovery:
            try:
                preserved_discovery = preserve_discovered_tables_for_incomplete_run(
                    auth_file.parent / "data_access" / "discovered_uc_tables.auto.tfvars",
                    all_space_tables,
                    footprint_entries,
                )
            except ValueError as e:
                print(f"ERROR: {e}")
                sys.exit(1)
            if preserved_discovery:
                print(
                    "\n  Discovery incomplete or explicitly bounded; preserving and "
                    f"regenerating governance for {len(preserved_discovery)} persisted table(s)."
                )

        if not args.dry_run:
            try:
                persist_discovered_uc_tables(
                    auth_file.parent / "data_access" / "discovered_uc_tables.auto.tfvars",
                    all_space_tables,
                    table_agents=discovered_table_agents,
                    merge_existing=target_space_cfg is not None or preserve_existing_discovery,
                )
            except ValueError as e:
                print(f"ERROR: {e}")
                sys.exit(1)
    else:
        # --tables narrows the requested scan, but it cannot narrow Terraform's
        # persisted grant input. Keep every already-discovered grant target in
        # masking/coverage and in the downstream semantic checks.
        try:
            preserved_discovery = preserve_discovered_tables_for_incomplete_run(
                auth_file.parent / "data_access" / "discovered_uc_tables.auto.tfvars",
                all_space_tables,
                footprint_entries,
            )
        except ValueError as e:
            print(f"ERROR: {e}")
            sys.exit(1)

    # Downstream fail-closed checks consume auth_cfg["uc_tables"]. Perform this
    # merge only after preservation so no granted table bypasses those checks.
    existing_top = list(auth_cfg.get("uc_tables") or [])
    auth_cfg["uc_tables"] = list(dict.fromkeys(all_space_tables + existing_top))
    return (footprint_entries, all_space_tables, api_genie_configs, genie_config_sources,
            reviewed_genie_names, genie_space_id_to_name)


def _load_table_ddl(args, auth_cfg: dict, auth_file: Path, ddl_dir: Path, out_dir: Path,
                    footprint_entries: list, all_space_tables: list[str]):
    """Resolve the agent footprint and load its DDL (live, or from ddl/ in legacy mode).

    Returns (agent_footprint, table_refs, ddl_text, catalog, schema, catalog_schemas).
    """
    catalog = args.catalog or ""
    schema = args.schema or ""

    catalog_schemas: list[tuple[str, str]] | None = None

    # This canonical object is the single source for DDL/classification scan
    # scope and, consequently, the classified-column coverage denominator.
    configured = list(auth_cfg.get("uc_tables") or []) + footprint_entries
    declared = (
        list(dict.fromkeys(args.footprint + all_space_tables))
        if args.footprint
        else (
            list(dict.fromkeys(args.tables + all_space_tables))
            if args.tables
            else configured
        )
    )
    # Deterministic envs keep governing tables every agent dropped (until
    # make ungovern), so their tags are regenerated rather than removed.
    from scripts.sticky_governance import GovernedTablesError, load_governed_tables
    try:
        declared = list(dict.fromkeys(list(declared) + load_governed_tables(auth_file.parent)))
    except GovernedTablesError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
    agent_footprint = discover_agent_footprint(declared_footprint=declared)
    table_refs = footprint_table_refs(agent_footprint) or None

    if table_refs:
        source = "--footprint CLI" if args.footprint else ("--tables CLI" if args.tables else "agent footprint")
        column_count = sum(len(item.get("columns") or []) for item in agent_footprint)
        print(f"  Footprint: {len(agent_footprint)} table(s), {column_count} explicitly scoped column(s)")
        print(f"  Provider: {args.provider}")
        print(f"  Out dir:  {out_dir}")
        print(f"  Tables:   {', '.join(table_refs)} (from {source})")
        print()

        ddl_text, catalog_schemas = fetch_tables_from_databricks(
            table_refs, auth_cfg,
        )
        ddl_text = scope_ddl_to_footprint(ddl_text, agent_footprint)

        if not catalog or not schema:
            if not catalog_schemas:
                print("ERROR: No tables found — cannot determine UDF deployment location.")
                print("  Use --catalog and --schema to specify explicitly.")
                sys.exit(1)
            catalog = catalog or catalog_schemas[0][0]
            schema = schema or catalog_schemas[0][1]

        if catalog_schemas and len(catalog_schemas) > 1:
            print("  Masking UDFs will be deployed to:")
            for cat, sch in catalog_schemas:
                print(f"    - {cat}.{sch}")
        else:
            print(f"  Masking UDFs will be deployed to: {catalog}.{schema}")

        # Save fetched DDLs for inspection
        ddl_dir.mkdir(parents=True, exist_ok=True)
        fetched_path = ddl_dir / "_fetched.sql"
        fetched_path.write_text(ddl_text + "\n")
        print(f"  Fetched DDLs saved to: {fetched_path}")
    else:
        # Legacy mode: read from ddl/ directory
        if not catalog:
            print("ERROR: --catalog is required when using DDL files (no uc_tables configured).")
            sys.exit(1)
        if not schema:
            print("ERROR: --schema is required when using DDL files (no uc_tables configured).")
            sys.exit(1)

        if not ddl_dir.exists():
            print(f"\nERROR: DDL directory '{ddl_dir}' does not exist.")
            print(f"  mkdir -p {ddl_dir}")
            print("  # Then place your CREATE TABLE .sql files there")
            sys.exit(1)

        print(f"  Catalog:  {catalog}")
        print(f"  Schema:   {schema}")
        print(f"  Provider: {args.provider}")
        print(f"  DDL dir:  {ddl_dir}")
        print(f"  Out dir:  {out_dir}")
        print()

        ddl_text = load_ddl_files(ddl_dir)
    return agent_footprint, table_refs, ddl_text, catalog, schema, catalog_schemas


def _build_generation_prompt(args, auth_cfg: dict, target_space_cfg, ddl_text: str, catalog_schemas,
                             group_names, countries, industries, deterministic_mode: bool):
    """The model prompt (None when deterministic) and the overlay detection comments.

    Exits after printing on --dry-run.
    """
    # Collect space names from config so the LLM uses them verbatim as
    # genie_space_configs keys instead of inventing its own titles.
    configured_space_names: list[str] | None = None
    if not args.tables:
        _spaces = auth_cfg.get("genie_spaces", [])
        if target_space_cfg is not None:
            # Per-space mode: only the target space name matters
            _spaces = [target_space_cfg]
        names = [s.get("name") for s in _spaces if s.get("name")]
        if names:
            configured_space_names = names

    overlay_detection_comments = ""
    if industries and not deterministic_mode:
        _, overlay_detection_comments = build_industry_detection_guidance(
            ddl_text,
            industries,
        )

    if deterministic_mode:
        prompt = None
        if args.dry_run:
            print("  DRY RUN — deterministic governance builds no prompt and calls no model.")
            sys.exit(0)
    else:
        prompt = build_prompt(
            ddl_text,
            catalog_schemas=catalog_schemas,
            group_names=group_names,
            per_space_name=args.space if args.space else None,
            space_names=configured_space_names,
            mode=args.mode,
            countries=countries,
            industries=industries,
            create_groups=args.create_groups,
        )

    if args.dry_run:
        print("=" * 60)
        print("  DRY RUN — Prompt that would be sent:")
        print("=" * 60)
        print(prompt)
        sys.exit(0)
    return prompt, overlay_detection_comments


def _resolve_classification(args, auth_cfg: dict, table_refs, ddl_text: str, deterministic_mode: bool):
    """The sensitivity source and, in a deterministic env, the governance model.

    Returns (classification_source, deterministic_model); both before any write.
    """
    # Resolve the sensitivity source before any model call. When classification
    # is enabled, native class.* is required unless the operator explicitly opts
    # out; a footprint whose tags haven't landed yet stops here, with the agent's
    # discovered tables already persisted above and no model call spent.
    classification_source = None
    if args.mode != "genie":
        native_expected = bool(auth_cfg.get("enable_classification"))
        try:
            classification_source = _fetch_live_classification_source(
                table_refs,
                auth_cfg,
                require_native=native_expected and not args.allow_llm_sensitivity,
            )
        except NativeClassificationRequiredError as exc:
            for line in native_classification_stop(
                exc, table_refs or [], WORK_DIR.name, deterministic=deterministic_mode
            ):
                print(line)
            sys.exit(1)

    # Built before anything is written, so a refusal leaves generated/ as it was.
    deterministic_model = None
    if deterministic_mode and args.mode != "genie":
        from governance_policies import DeterministicGovernanceError
        if classification_source is None:
            print("ERROR: deterministic governance is computed from native class.* tags, and none "
                  "were read; set enable_classification = true and wait for the tags")
            sys.exit(1)
        try:
            deterministic_model = deterministic_model_for(
                auth_cfg,
                classification_source,
                ddl_text,
                env_dir=WORK_DIR,
                refuse_ignored_raw_overrides=True,
            )
        except DeterministicGovernanceError as exc:
            print(f"ERROR: {exc}")
            sys.exit(1)
    return classification_source, deterministic_model


def _load_reviewed_rules(args, deterministic_mode: bool):
    """The reviewed rules of a prior run and the masking functions it defined."""
    # ── Reviewed rules from a prior run stick (additive merge after drafting) ──
    # The assembled generated/ draft is the reviewed rule set, also in --space
    # mode. Genie mode drafts no rules, so it has nothing to merge.
    from scripts.merge_space_configs import extract_function_names, load_reviewed_rules
    reviewed_rules = None
    # Functions the masking SQL defined before this run; only ones added since
    # are pruned when no policy uses them.
    _prior_sql_path = Path(args.out_dir).resolve() / "masking_functions.sql"
    try:
        prior_function_names = extract_function_names(_prior_sql_path.read_text())
    except FileNotFoundError:
        prior_function_names = set()
    if args.mode != "genie" and not deterministic_mode:
        try:
            reviewed_rules = load_reviewed_rules(Path(args.out_dir).resolve())
        except ValueError as e:
            if not args.allow_rule_changes:
                print(f"ERROR: {e}")
                sys.exit(1)
    return reviewed_rules, prior_function_names


def _draft_with_model(args, auth_cfg: dict, prompt, out_dir: Path, all_cs, deterministic_mode: bool, *,
                      champion_flow: bool, countries, industries, catalog_schemas, classification_source,
                      agent_footprint, target_space_cfg, space_key: str, api_genie_configs: dict,
                      genie_config_sources: dict, reviewed_genie_names: set, genie_space_id_to_name: dict,
                      overlay_detection_comments: str):
    """Draft with the model, write the files and repair the draft (legacy, non-deterministic).

    Returns (hcl_block, sql_block, sql_path, tfvars_path, response_path); sql_path
    and tfvars_path are None when that file was not written.
    """
    call_fn, model, sql_block, hcl_block, response_path = _call_model(args, auth_cfg, prompt, out_dir)

    _write_tuning_checklist(out_dir, deterministic_mode)

    sql_block, sql_path = _write_masking_sql(args, out_dir, all_cs, sql_block, deterministic_mode)

    # The model-free deterministic draft is complete: none of the model-output
    # repairs below apply to it.
    tfvars_path = None
    if hcl_block and not deterministic_mode:
        hcl_block, sql_block, sql_path, tfvars_path = _repair_model_draft(
            args, auth_cfg, prompt, out_dir, all_cs, call_fn, model, hcl_block, sql_block, sql_path,
            champion_flow=champion_flow, countries=countries, industries=industries,
            catalog_schemas=catalog_schemas, classification_source=classification_source,
            agent_footprint=agent_footprint, target_space_cfg=target_space_cfg, space_key=space_key,
            api_genie_configs=api_genie_configs, genie_config_sources=genie_config_sources,
            reviewed_genie_names=reviewed_genie_names, genie_space_id_to_name=genie_space_id_to_name,
            overlay_detection_comments=overlay_detection_comments,
        )
    return hcl_block, sql_block, sql_path, tfvars_path, response_path


def _call_model(args, auth_cfg: dict, prompt, out_dir: Path):
    """Call the model and save its full response; returns (call_fn, model, sql_block, hcl_block, response_path)."""
    if args.provider == "databricks":
        configure_databricks_env(auth_cfg)

    provider_cfg = PROVIDERS[args.provider]
    model = resolve_model(args.provider, args.model)
    call_fn = provider_cfg["call"]


    response_text = call_with_retries(call_fn, prompt, model, args.max_retries)

    sql_block, hcl_block = extract_code_blocks(response_text)

    if not sql_block:
        print("\nWARNING: Could not extract SQL code block from the response.")
        print("  The full response will be saved to generated_response.md for manual extraction.\n")
    if not hcl_block:
        print("\nWARNING: Could not extract HCL code block from the response.")
        print("  The full response will be saved to generated_response.md for manual extraction.\n")

    out_dir.mkdir(parents=True, exist_ok=True)

    response_path = out_dir / "generated_response.md"
    response_path.write_text(response_text)
    print(f"\n  Full LLM response saved to: {response_path}")
    return call_fn, model, sql_block, hcl_block, response_path


def _write_tuning_checklist(out_dir: Path, deterministic_mode: bool) -> None:
    """Write generated/TUNING.md for a model draft."""
    tuning_md = f"""# Review & Tune (Before Apply)

This folder contains a **first draft** of:
- `masking_functions.sql` — masking UDFs + row filter functions
- `abac.auto.tfvars` — groups, tags, FGAC policies, and Genie agent config

Before you apply, tune for your business roles, security requirements, and Genie accuracy:

## Checklist — Genie Accuracy (review first)

- **Benchmarks**: Each benchmark question must be **unambiguous and self-contained**. The natural-language question and its ground-truth SQL must agree on the exact scope — e.g., "What is the average risk score for **active** customers?" (not "What is the average customer risk score?"). Run benchmarks in the Genie UI after apply to verify accuracy.
- **SQL filters**: Do the default WHERE clauses match your business definitions? (e.g., "active customers" = `CustomerStatus = 'Active'`, "completed transactions" = `TransactionStatus = 'Completed'`). These filters guide Genie's SQL generation.
- **SQL measures**: Are the standard metrics correct? (e.g., total revenue = `SUM(Amount)`, average risk = `AVG(RiskScore)`).
- **SQL expressions**: Are the computed dimensions useful? (e.g., transaction year, age bucket).
- **Join specs**: Do the join conditions between tables use the correct keys? Incorrect joins cause wrong results across all multi-table queries.
- **Instructions**: Does the instruction text define business defaults (e.g., "customer" means active by default) and domain conventions (date handling, metric calculations)?

## Checklist — ABAC & Masking

- **Groups and personas**: Do the groups map to real business roles?
- **Sensitive columns**: Are the right columns tagged (PII/PHI/financial/etc.)?
- **Masking behavior**: Are you using the right approach (partial, redact, hash) per sensitivity and use case?
- **Row filters and exceptions**: Are filters too broad/strict? Are exceptions minimal and intentional?

## Checklist — Genie agent Metadata & ACLs

- **Genie title & description**: Does the AI-generated title/description accurately represent the space?
- **Genie sample questions**: Do the sample questions reflect what business users will ask?
- **Per-space ACLs (`acl_groups`)**: Each space lists which groups get `CAN_RUN` access. Verify that:
  - Each space includes all groups that need access
  - Groups that should NOT see this space are excluded
  - Set durable per-agent `acl_groups` only on `genie_spaces[]` in `env.auto.tfvars`
  - Explicit `acl_groups = []` means nobody; omission derives fresh from policies (legacy mode only)
  - ACL fields in the generated draft are ignored
- **Validate before apply**: Run validation before `terraform apply`.

## Suggested workflow

1. Review and edit `masking_functions.sql` and `abac.auto.tfvars` in `generated/`.
2. Validate after each change:
   ```bash
   make validate-generated
   ```
3. When ready, apply (validates again, promotes shared account + workspace config, then runs terraform):
   ```bash
   make apply
   ```

"""

    if not deterministic_mode:
        tuning_path = out_dir / "TUNING.md"
        # Exactly one trailing newline: git diff --check flags a trailing blank line.
        tuning_path.write_text(tuning_md.rstrip("\n") + "\n")
        print(f"  Tuning checklist written to: {tuning_path}")


def _write_masking_sql(args, out_dir: Path, all_cs, sql_block, deterministic_mode: bool):
    """Write the model's masking_functions.sql (none in genie mode); returns (sql_block, sql_path)."""
    sql_path = None
    if sql_block and args.mode == "genie" and not deterministic_mode:
        # Genie mode: masking functions are owned by the governance team; discard SQL output.
        print("  [genie mode] Skipping masking_functions.sql (managed by governance team)")
        sql_block = None

    if sql_block and not deterministic_mode:
        targets = ", ".join(f"{c}.{s}" for c, s in all_cs)
        sql_header = (
            "-- ============================================================================\n"
            "-- GENERATED MASKING FUNCTIONS (FIRST DRAFT)\n"
            "-- ============================================================================\n"
            f"-- Target(s): {targets}\n"
            "-- Next: review generated/TUNING.md, tune if needed, then run this SQL.\n"
            "-- ============================================================================\n\n"
        )

        # Ensure USE CATALOG/USE SCHEMA directives are present at the top.
        # The LLM may omit them, causing deploy_masking_functions.py to
        # deploy into the default catalog (main) which may not exist.
        sql_prefix = ""
        if all_cs and not re.search(r"USE\s+CATALOG\s+\S+", sql_block, re.IGNORECASE):
            cat0, sch0 = all_cs[0]
            sql_prefix = f"USE CATALOG {cat0};\nUSE SCHEMA {sch0};\n\n"

        final_sql = sql_header + sql_prefix + sql_block
        sql_path = out_dir / "masking_functions.sql"
        sql_path.write_text(final_sql + "\n")
        print(f"  masking_functions.sql written to: {sql_path}")
        print(f"    Target schemas: {targets}")
    return sql_block, sql_path


def _repair_model_draft(args, auth_cfg: dict, prompt, out_dir: Path, all_cs, call_fn, model, hcl_block,
                        sql_block, sql_path, *, champion_flow: bool, countries, industries, catalog_schemas,
                        classification_source, agent_footprint, target_space_cfg, space_key: str,
                        api_genie_configs: dict, genie_config_sources: dict, reviewed_genie_names: set,
                        genie_space_id_to_name: dict, overlay_detection_comments: str):
    """Write the model's abac.auto.tfvars and run every autofix, the semantic check and the
    per-space merge on it. Returns (hcl_block, sql_block, sql_path, tfvars_path).
    """
    hcl_header, hcl_block, tfvars_path, _configured_spaces = _write_model_tfvars(
        args, auth_cfg, out_dir, hcl_block, champion_flow, api_genie_configs, genie_space_id_to_name,
        genie_config_sources, reviewed_genie_names, overlay_detection_comments,
    )

    _autofix_model_draft(
        args, auth_cfg, out_dir, tfvars_path, sql_path, sql_block, countries, industries,
        catalog_schemas, classification_source, agent_footprint, target_space_cfg,
    )

    _remove_unbacked_type_tags(tfvars_path, sql_path, sql_block)

    _autofix_conditions_final_pass(args, tfvars_path, sql_path, sql_block, _configured_spaces)

    hcl_block, sql_block, sql_path = _semantic_check_with_retry(
        args, auth_cfg, prompt, out_dir, all_cs, call_fn, model, tfvars_path, hcl_header, hcl_block,
        sql_block, sql_path, _configured_spaces,
        countries=countries, industries=industries, catalog_schemas=catalog_schemas,
        classification_source=classification_source, agent_footprint=agent_footprint,
        target_space_cfg=target_space_cfg, api_genie_configs=api_genie_configs,
        genie_config_sources=genie_config_sources, reviewed_genie_names=reviewed_genie_names,
        genie_space_id_to_name=genie_space_id_to_name,
        overlay_detection_comments=overlay_detection_comments,
    )

    _merge_or_bootstrap_spaces(args, auth_cfg, out_dir, tfvars_path, hcl_block, target_space_cfg, space_key)
    return hcl_block, sql_block, sql_path, tfvars_path


def _write_model_tfvars(args, auth_cfg: dict, out_dir: Path, hcl_block: str, champion_flow: bool,
                        api_genie_configs: dict, genie_space_id_to_name: dict, genie_config_sources: dict,
                        reviewed_genie_names: set, overlay_detection_comments: str):
    """Sanitize and mode-filter the model's HCL, import Genie config and write abac.auto.tfvars.

    Returns (hcl_header, hcl_block, tfvars_path, _configured_spaces).
    """
    if args.mode == "genie" and champion_flow:
        hcl_header = (
            "# ============================================================================\n"
            "# IMPORTED GENIE AGENT CONFIG (walkthrough Dev section — genie mode)\n"
            "# ============================================================================\n"
            "# Only genie_space_configs is produced in this mode. The protection rules\n"
            "# are drafted later in the Dev section by: make generate ENV=" + WORK_DIR.name + "\n"
            "# ============================================================================\n\n"
        )
    elif args.mode == "genie":
        hcl_header = (
            "# ============================================================================\n"
            "# GENERATED GENIE CONFIG (FIRST DRAFT — genie mode)\n"
            "# ============================================================================\n"
            "# NOTE: ABAC governance (groups, tag policies, tag assignments, masking\n"
            "# functions) is owned by the central Data Governance team and is NOT\n"
            "# generated here.  Only genie_space_configs is produced in this mode.\n"
            "# Tune the following before apply:\n"
            "# - genie_space_configs (titles, instructions, sample questions, SQL)\n"
            "# Then run: make apply-genie ENV=...\n"
            "# ============================================================================\n\n"
        )
    else:
        hcl_header = (
            "# ============================================================================\n"
            "# GENERATED ABAC CONFIG (FIRST DRAFT)\n"
            "# ============================================================================\n"
            "# NOTE: Authentication comes from auth.auto.tfvars, environment from env.auto.tfvars.\n"
            "# Tune the following before apply:\n"
            "# - groups (business roles)\n"
            "# - tag_assignments (what data is considered sensitive)\n"
            "# - fgac_policies (who sees what, and how)\n"
            "# Then validate before promoting into shared account + workspace config:\n"
            "#   python validate_abac.py generated/abac.auto.tfvars generated/masking_functions.sql\n"
            "# ============================================================================\n\n"
        )

    hcl_block = sanitize_tfvars_hcl(hcl_block)
    trimmed_hcl, genie_tail_repairs = _trim_incomplete_genie_tail(hcl_block)
    if genie_tail_repairs:
        hcl_block = trimmed_hcl
        print(
            "  [AUTOFIX] Trimmed incomplete trailing Genie section from generated tfvars"
        )

    # ── Mode-based output filtering ───────────────────────────────────────
    if args.mode == "governance":
        # Strip genie_space_configs — BU teams manage Genie content independently.
        hcl_block = remove_hcl_top_level_block(hcl_block, "genie_space_configs")
        print("  [governance mode] Stripped genie_space_configs from output")
    elif args.mode == "genie":
        # Strip all ABAC sections — governance team manages them centrally.
        hcl_block = strip_abac_for_genie_mode(hcl_block)
        # Remove any LLM-generated comment placeholders for the omitted sections
        # (e.g. "# tag_assignments = [] — managed centrally").  The LLM sometimes
        # acknowledges suppressed sections via commented-out examples despite the
        # prompt instructions.
        _abac_comment_re = re.compile(
            r"^#[^\n]*(tag_assignments|fgac_policies|tag_policies|group_members)[^\n]*\n",
            re.MULTILINE,
        )
        hcl_block = _abac_comment_re.sub("", hcl_block)
        print("  [genie mode] Stripped ABAC sections from output (groups, tag_policies, tag_assignments, fgac_policies)")
        print("  [genie mode] Tip: set genie_only = true in env.auto.tfvars for least-privilege SP access (Workspace Admin only)")

    # ── Strip legacy Genie keys according to environment ownership ────────
    # The LLM sometimes hallucinates legacy single-space keys (genie_space_title,
    # genie_space_description, etc.) even when env.auto.tfvars has no genie_spaces.
    # Strip them to prevent Terraform from creating an unexpected Genie agent.
    _configured_spaces = auth_cfg.get("genie_spaces", [])
    if _configured_spaces:
        _before = hcl_block
        hcl_block = strip_multi_space_legacy_genie_keys(hcl_block)
        if hcl_block != _before:
            print("  [auto-strip] Removed flat legacy Genie fields from multi-space draft")
    elif args.mode not in ("genie",) and not args.space:
        _legacy_genie_block_keys = (
            "genie_space_configs",
            "genie_benchmarks",
            "genie_sql_filters",
            "genie_sql_expressions",
            "genie_sql_measures",
            "genie_join_specs",
        )
        _legacy_genie_list_keys = (
            "genie_sample_questions",
            "genie_acl_groups",
        )
        # Scalar string assignments (genie_space_title = "...", etc.)
        _legacy_genie_scalar_re = re.compile(
            r'^\s*(?:genie_space_title|genie_space_description|genie_instructions)\s*=\s*"[^"]*"\s*$',
            re.MULTILINE,
        )
        _stripped_any = False
        for _key in _legacy_genie_block_keys:
            _before = hcl_block
            hcl_block = remove_hcl_top_level_block(hcl_block, _key)
            if hcl_block != _before:
                _stripped_any = True
        for _key in _legacy_genie_list_keys:
            _before = hcl_block
            hcl_block = remove_hcl_top_level_list(hcl_block, _key)
            if hcl_block != _before:
                _stripped_any = True
        _before = hcl_block
        hcl_block = _legacy_genie_scalar_re.sub("", hcl_block)
        if hcl_block != _before:
            _stripped_any = True
        if _stripped_any:
            print("  [auto-strip] Removed LLM-generated Genie config (no genie_spaces configured in env.auto.tfvars)")

    # ── Inject API-parsed genie_space_configs for existing spaces ─────────
    # The LLM generates genie_space_configs from DDL, but for spaces with a
    # genie_space_id the UI config is authoritative. Replace the LLM-generated
    # block with the verbatim parse from the Genie agent API.
    # Skip in governance mode — genie_space_configs is managed by BU teams.
    if args.mode != "governance":
        hcl_block = inject_imported_genie_config(
            hcl_block, out_dir / "abac.auto.tfvars", api_genie_configs, genie_space_id_to_name,
            genie_config_sources, reviewed_genie_names,
        )

    tfvars_path = out_dir / "abac.auto.tfvars"
    extra_comments = overlay_detection_comments if overlay_detection_comments else ""
    tfvars_path.write_text(hcl_header + extra_comments + hcl_block + "\n")
    if _configured_spaces:
        n_draft_acls = strip_draft_genie_acl_fields(tfvars_path)
        if n_draft_acls:
            print(
                f"  [auto-strip] Removed {n_draft_acls} model/API ACL field(s); "
                "set durable ACLs on genie_spaces[] in env.auto.tfvars"
            )
    print(f"  abac.auto.tfvars written to: {tfvars_path}")

    fix_hcl_syntax(tfvars_path)
    if _configured_spaces:
        strip_draft_genie_acl_fields(tfvars_path)
    return hcl_header, hcl_block, tfvars_path, _configured_spaces


def _autofix_model_draft(args, auth_cfg: dict, out_dir: Path, tfvars_path: Path, sql_path, sql_block,
                         countries, industries, catalog_schemas, classification_source, agent_footprint,
                         target_space_cfg) -> None:
    """The ordered autofix chain on a model draft: tags, functions, policies, Genie config, treatments."""
    n_canonical = autofix_canonical_tag_vocabulary(tfvars_path)
    if n_canonical:
        print(f"  Auto-fixed: normalized {n_canonical} tag vocabulary reference(s)")

    n_normalized = autofix_ambiguous_tag_values(tfvars_path)
    if n_normalized:
        print(f"  Auto-fixed: normalized {n_normalized} ambiguous tag_assignment value(s)")

    # Run autofix_invalid_tag_values BEFORE autofix_tag_policies so that
    # LLM typos (e.g. "masked_card" when the policy defines "masked_card_last4")
    # are removed rather than being promoted into the policy's allowed-values list
    # by the subsequent autofix_tag_policies call.
    n_bad_vals = autofix_invalid_tag_values(tfvars_path)
    if n_bad_vals:
        print(f"  Auto-fixed: removed {n_bad_vals} tag_assignment(s) with invalid tag_value(s)")

    # autofix_tag_policies adds values that are genuinely used in assignments
    # but were accidentally omitted from the policy definition.  Running it
    # after autofix_invalid_tag_values ensures it only promotes real values,
    # not LLM typos that were already stripped above.
    n_fixed = autofix_tag_policies(tfvars_path, auth_cfg)
    if n_fixed:
        print(f"  Auto-fixed {n_fixed} missing tag_policy value(s)")

    n_undef = autofix_undefined_tag_refs(tfvars_path)
    if n_undef:
        print(f"  Auto-fixed: removed {n_undef} item(s) referencing undefined tag_key(s)")

    # Strip bodyless CREATE FUNCTION statements (LLM sometimes emits a
    # signature with no RETURN). They fail Databricks deploy with "SQL
    # functions should have a function definition" — must run BEFORE
    # overlay injection so the overlay's correct version replaces them.
    n_bodyless = autofix_remove_bodyless_functions(sql_path if sql_block else None)
    if n_bodyless:
        print(f"  Auto-fixed: removed {n_bodyless} bodyless CREATE FUNCTION statement(s)")

    # Inject overlay-provided functions BEFORE adding missing FGAC policies,
    # so that row filter functions (e.g. filter_aml_compliance) are available
    # when autofix_missing_fgac_policies looks for a function to cover
    # uncovered tag assignments.
    n_overlay_fns = autofix_inject_overlay_functions(
        sql_path if sql_block else None,
        countries=countries, industries=industries,
        catalog_schemas=catalog_schemas,
    )
    if n_overlay_fns:
        print(f"  Auto-fixed: injected {n_overlay_fns} overlay-provided masking function(s)")

    # Skip PII autofix in genie mode — tag_assignments are managed by the governance team
    if args.mode != "genie":
        n_pii_tags = autofix_untagged_pii_columns(
            tfvars_path,
            ddl_path=out_dir / "ddl" / "_fetched.sql" if out_dir else None,
            sql_path=sql_path if sql_block else None,
            classification_source=classification_source,
            agent_footprint=agent_footprint,
            authoritative_classification=classification_source is not None,
        )
        if n_pii_tags:
            print(f"  Auto-fixed: added {n_pii_tags} tag_assignment(s) for untagged PII columns")
            # PII autofix may introduce new tag keys (e.g. financial_sensitivity)
            # that don't exist in tag_policies yet.  Run tag_policies autofix now
            # so the new keys/values are registered before missing-policy detection.
            n_pii_tp = autofix_tag_policies(tfvars_path, auth_cfg)
            if n_pii_tp:
                print(f"  Auto-fixed: added {n_pii_tp} tag_policy value(s) for PII-detected tags")

    # Repair HCL before missing-policy detection — autofix_untagged_pii_columns
    # inserts tag_assignments via regex which can leave missing commas between
    # the last existing entry and the new entries, causing hcl2 parse failures.
    fix_hcl_syntax(tfvars_path)

    n_repaired = autofix_missing_fgac_policies(tfvars_path, sql_path if sql_block else None)
    if n_repaired:
        print(f"  Auto-fixed: added {n_repaired} fgac_policy/ies for uncovered sensitive tags")

    # Second pass: autofix_missing_fgac_policies (above) may have injected
    # new hasTagValue() conditions referencing values that weren't in the
    # original tag_policies.  Re-run autofix_tag_policies to pick them up.
    n_fixed_2 = autofix_tag_policies(tfvars_path, auth_cfg)
    if n_fixed_2:
        print(f"  Auto-fixed {n_fixed_2} additional missing tag_policy value(s) (second pass)")

    # Skip Genie config autofixes in governance mode — genie_space_configs
    # was already stripped and these autofixes would re-add it.
    if args.mode != "governance":
        n_fields = autofix_genie_config_fields(tfvars_path)
        if n_fields:
            print(f"  Auto-fixed: added {n_fields} missing required field(s) in genie_space_configs")

        n_missing_spaces = autofix_missing_genie_space_entries(tfvars_path, auth_cfg)
        if n_missing_spaces:
            print(f"  Auto-fixed: added {n_missing_spaces} missing genie_space_configs entr(y/ies)")

        if target_space_cfg is None:
            env_tfvars = tfvars_path.parent.parent / "env.auto.tfvars"
            n_acl = autofix_acl_groups(
                tfvars_path,
                env_tfvars if env_tfvars.exists() else None,
                defer_unmapped=args.mode == "genie",
            )
            if n_acl:
                print(f"  Derived ACL sidecar for {n_acl} Genie agent(s)")

    if args.mode != "genie":
        n_treatments, n_native_sources = derive_and_finalize_treatments(
            tfvars_path,
            native_authoritative=classification_source is not None,
        )
        if n_treatments:
            print(f"  Derived GenieRails enforcement treatments ({n_treatments} change(s))")
        if n_native_sources:
            print(
                "  Native classification authoritative: removed "
                f"{n_native_sources} redundant source-family assignment(s)"
            )

        ensure_derived_treatment_functions(
            tfvars_path, sql_path if sql_block else None,
        )

    # Check the hard UC quota after Option-B has collapsed masks to one
    # policy per treatment/catalog. Never delete policies to fit the cap.
    autofix_fgac_policy_count(tfvars_path)

    n_fn_canonical = autofix_canonical_function_names(tfvars_path, sql_path if sql_block else None)
    if n_fn_canonical:
        print(f"  Auto-fixed: normalized {n_fn_canonical} function name(s) to canonical forms")

    n_fn_refs = autofix_invalid_function_refs(tfvars_path, sql_path if sql_block else None)
    if n_fn_refs:
        print(f"  Auto-fixed: corrected {n_fn_refs} invalid function reference(s) in fgac_policies")

    n_arg_mismatch = autofix_fgac_arg_count_mismatch(tfvars_path, sql_path if sql_block else None)
    if n_arg_mismatch:
        print(f"  Auto-fixed: removed {n_arg_mismatch} fgac_policy/ies with function arg count mismatch")

    n_bad_col_refs = autofix_row_filter_column_refs(tfvars_path, sql_path if sql_block else None)
    if n_bad_col_refs:
        print(f"  Auto-fixed: removed {n_bad_col_refs} row filter policy/ies referencing non-existent columns")

    n_cat_mismatch = autofix_function_category_mismatch(tfvars_path, sql_path if sql_block else None)
    if n_cat_mismatch:
        print(f"  Auto-fixed: corrected {n_cat_mismatch} function/category mismatch(es) in fgac_policies")


def _remove_unbacked_type_tags(tfvars_path: Path, sql_path, sql_block) -> None:
    """Drop type-specific tags and their policies whose masking function is not in the SQL."""
    # Remove policies that reference type-specific tags (e.g. financial_sensitivity)
    # when the required masking function isn't available. The LLM sometimes generates
    # these tags even without the corresponding overlay — leave them uncovered so
    # the cleanup removes both the policy and the tag assignment.
    # Repair HCL first — intermediate autofixes may have introduced syntax issues
    # that would cause hcl2.loads() to fail silently in the cleanup below.
    fix_hcl_syntax(tfvars_path)
    _avail = _parse_sql_function_names(sql_path if sql_block else None)
    # Map: (tag_key, tag_value) → required function.
    # If the function isn't available, remove both policies AND tag assignments.
    _type_tag_fn_map = [
        ("financial_sensitivity", "rounded_amounts", "mask_amount_rounded"),
        ("pii_level", "masked_dob", "mask_date_to_year"),
    ]
    for _tag_key, _tag_val, _required_fn in _type_tag_fn_map:
        if _avail and _required_fn not in _avail:
            try:
                import hcl2 as _hcl_tc
                _tc_cfg = _hcl_tc.loads(tfvars_path.read_text())
                _tc_text = tfvars_path.read_text()
                _tc_removed = 0
                # Remove policies referencing this tag — use brace-counting
                # (nested blocks like column_mask = { ... } break [^}]* regex)
                for _p in _tc_cfg.get("fgac_policies", []):
                    _cond = (_p.get("match_condition", "") or "") + " " + (_p.get("when_condition", "") or "")
                    if _tag_val in _cond:
                        _pname = _p.get("name", "")
                        if _pname:
                            _sec = _find_bracket_section(_tc_text, "fgac_policies")
                            if _sec:
                                _sec_start, _sec_end = _sec
                                _sec_txt = _tc_text[_sec_start:_sec_end]
                                _blks = _find_brace_blocks(_sec_txt)
                                for _bs, _be in reversed(_blks):
                                    _bt = _sec_txt[_bs:_be + 1]
                                    if re.search(r'name\s*=\s*"' + re.escape(_pname) + r'"', _bt):
                                        # Determine removal range including trailing comma/whitespace
                                        _abs_s = _sec_start + _bs
                                        _abs_e = _sec_start + _be + 1
                                        while _abs_e < len(_tc_text) and _tc_text[_abs_e] in (",", " ", "\t"):
                                            _abs_e += 1
                                        while _abs_s > 0 and _tc_text[_abs_s - 1] in (" ", "\t"):
                                            _abs_s -= 1
                                        if _abs_s > 0 and _tc_text[_abs_s - 1] == "\n":
                                            _abs_s -= 1
                                        _tc_text = _tc_text[:_abs_s] + _tc_text[_abs_e:]
                                        _tc_removed += 1
                                        break
                # Always remove tag assignments for this tag_key+tag_value
                # (even if 0 policies removed — LLM may generate tags without policies)
                _ta_sec = _find_bracket_section(_tc_text, "tag_assignments")
                _ta_removed = False
                if _ta_sec:
                    _ta_start, _ta_end = _ta_sec
                    _ta_sec_txt = _tc_text[_ta_start:_ta_end]
                    _ta_blks = _find_brace_blocks(_ta_sec_txt)
                    for _bs, _be in reversed(_ta_blks):
                        _bt = _ta_sec_txt[_bs:_be + 1]
                        if (re.search(r'tag_key\s*=\s*"' + re.escape(_tag_key) + r'"', _bt)
                                and re.search(r'tag_value\s*=\s*"' + re.escape(_tag_val) + r'"', _bt)):
                            _abs_s = _ta_start + _bs
                            _abs_e = _ta_start + _be + 1
                            while _abs_e < len(_tc_text) and _tc_text[_abs_e] in (",", " ", "\t"):
                                _abs_e += 1
                            while _abs_s > 0 and _tc_text[_abs_s - 1] in (" ", "\t"):
                                _abs_s -= 1
                            if _abs_s > 0 and _tc_text[_abs_s - 1] == "\n":
                                _abs_s -= 1
                            _tc_text = _tc_text[:_abs_s] + _tc_text[_abs_e:]
                            _ta_removed = True
                if _tc_removed or _ta_removed:
                    tfvars_path.write_text(_tc_text)
                    print(f"  [AUTOFIX] Removed {_tag_key}={_tag_val} policies/tags (function '{_required_fn}' not in SQL)")
            except Exception:
                pass


def _autofix_conditions_final_pass(args, tfvars_path: Path, sql_path, sql_block, _configured_spaces) -> None:
    """Condition autofixes, the final tag passes and the final governance-mode strip."""
    # Repair HCL syntax before condition-checking autofixes — intermediate
    # autofixes (e.g. autofix_missing_fgac_policies) may introduce issues
    # that cause hcl2.loads() to fail, silently skipping these checks.
    fix_hcl_syntax(tfvars_path)

    n_dup_masks = autofix_duplicate_column_masks(tfvars_path)
    if n_dup_masks:
        print(f"  Auto-fixed: removed {n_dup_masks} duplicate column mask policy/ies")

    n_forbidden = autofix_forbidden_conditions(tfvars_path)
    if n_forbidden:
        print(f"  Auto-fixed: removed {n_forbidden} fgac_policy/ies with unsupported condition functions")

    n_bad_cond_vals = autofix_invalid_condition_values(tfvars_path)
    if n_bad_cond_vals:
        print(f"  Auto-fixed: removed {n_bad_cond_vals} fgac_policy/ies with invalid tag values in conditions")

    n_malformed = autofix_malformed_conditions(tfvars_path)
    if n_malformed:
        print(f"  Auto-fixed: removed {n_malformed} fgac_policy/ies with malformed conditions")

    n_unsafe_filters = autofix_unsafe_row_filters(sql_path if sql_block else None)
    if n_unsafe_filters:
        print(f"  Auto-fixed: rewrote {n_unsafe_filters} row filter(s) with hallucinated column references")

    n_cross_cat = autofix_cross_catalog_function_deployment(tfvars_path, sql_path if sql_block else None)
    if n_cross_cat:
        print(f"  Auto-fixed: deployed {n_cross_cat} function(s) to additional catalog.schema pairs")

    # Final cleanup: re-run invalid tag values + ambiguous to catch anything
    # introduced by intermediate autofixes (e.g. autofix_missing_fgac_policies).
    n_final_bad = autofix_invalid_tag_values(tfvars_path)
    if n_final_bad:
        print(f"  Auto-fixed (final pass): removed {n_final_bad} tag_assignment(s) with invalid values")
    n_final_ambig = autofix_ambiguous_tag_values(tfvars_path)
    if n_final_ambig:
        print(f"  Auto-fixed (final pass): normalized {n_final_ambig} ambiguous tag_assignment value(s)")
    n_final_canonical = autofix_canonical_tag_vocabulary(tfvars_path)
    if n_final_canonical:
        print(f"  Auto-fixed (final pass): normalized {n_final_canonical} tag vocabulary reference(s)")

    # Uncovered sensitive assignments remain intact: validation/coverage
    # must block rather than silently shrinking the protected surface.

    # ── Final governance mode safety strip ─────────────────────────────────
    # Multiple code paths (autofixes, semantic retries) can re-introduce
    # genie_space_configs after the initial strip. This final pass ensures
    # the file is clean before validation.
    if args.mode == "governance":
        _gov_text = tfvars_path.read_text()
        _gov_cleaned = remove_hcl_top_level_block(_gov_text, "genie_space_configs")
        if _configured_spaces:
            _gov_cleaned = strip_multi_space_legacy_genie_keys(_gov_cleaned)
        if _gov_cleaned != _gov_text:
            tfvars_path.write_text(_gov_cleaned)
            print("  [governance mode] Final strip: removed genie_space_configs re-introduced by autofixes")


def _semantic_check_with_retry(args, auth_cfg: dict, prompt, out_dir: Path, all_cs, call_fn, model,
                               tfvars_path: Path, hcl_header: str, hcl_block, sql_block, sql_path,
                               _configured_spaces, *, countries, industries, catalog_schemas,
                               classification_source, agent_footprint, target_space_cfg,
                               api_genie_configs: dict, genie_config_sources: dict,
                               reviewed_genie_names: set, genie_space_id_to_name: dict,
                               overlay_detection_comments: str):
    """The semantic quality check, with one model re-draft on failure; returns (hcl_block, sql_block, sql_path)."""
    _semantic_retry_count = 0
    _semantic_max_retries = args.max_retries

    # ── Semantic quality check (catches LLM issues that autofix can't fix) ──
    semantic_errors, semantic_warnings = post_generate_semantic_check(tfvars_path, auth_cfg, mode=args.mode)
    if semantic_errors:
        _semantic_retry_count += 1
        if _semantic_retry_count < _semantic_max_retries:
            print(f"\n  [SEMANTIC CHECK FAILED] (attempt {_semantic_retry_count}/{_semantic_max_retries}):")
            for err in semantic_errors:
                print(f"    - {err}")
            print(f"  Re-generating with LLM...")
            response_text = call_with_retries(call_fn, prompt, model, 1)
            new_sql, new_hcl = extract_code_blocks(response_text)
            # Write new SQL FIRST so that HCL autofixes can see the
            # correct set of available functions (including overlay injects).
            if new_sql and args.mode != "genie":
                sql_block = new_sql
                # Ensure USE CATALOG/USE SCHEMA present (LLM may omit)
                if all_cs and not re.search(r"USE\s+CATALOG\s+\S+", sql_block, re.IGNORECASE):
                    cat0, sch0 = all_cs[0]
                    sql_block = f"USE CATALOG {cat0};\nUSE SCHEMA {sch0};\n\n" + sql_block
                sql_path = out_dir / "masking_functions.sql"
                sql_path.write_text(sql_block + "\n")
            if new_hcl:
                hcl_block = new_hcl
                # Re-apply mode-specific stripping on retry output
                if args.mode == "governance":
                    hcl_block = remove_hcl_top_level_block(hcl_block, "genie_space_configs")
                elif args.mode == "genie":
                    for _gk in ("groups", "tag_policies", "group_members"):
                        hcl_block = remove_hcl_top_level_block(hcl_block, _gk)
                    for _gk in ("tag_assignments", "fgac_policies"):
                        hcl_block = remove_hcl_top_level_list(hcl_block, _gk)
                if args.mode != "governance":
                    # Same import as the first attempt: the retry's model draft
                    # must not replace API or reviewed agent config.
                    hcl_block = inject_imported_genie_config(
                        hcl_block, tfvars_path, api_genie_configs, genie_space_id_to_name,
                        genie_config_sources, reviewed_genie_names,
                    )
                extra_comments = overlay_detection_comments if overlay_detection_comments else ""
                tfvars_path.write_text(hcl_header + extra_comments + hcl_block + "\n")
                if _configured_spaces:
                    strip_draft_genie_acl_fields(tfvars_path)
                fix_hcl_syntax(tfvars_path)
                if _configured_spaces:
                    strip_draft_genie_acl_fields(tfvars_path)
                autofix_canonical_tag_vocabulary(tfvars_path)
                autofix_ambiguous_tag_values(tfvars_path)
                autofix_invalid_tag_values(tfvars_path)
                autofix_tag_policies(tfvars_path, auth_cfg)
                autofix_undefined_tag_refs(tfvars_path)
                # Strip bodyless CREATE FUNCTION statements before
                # overlay injection — see main path comment above.
                autofix_remove_bodyless_functions(sql_path if sql_block else None)
                # Re-inject overlay functions (retry LLM may omit them)
                autofix_inject_overlay_functions(
                    sql_path if sql_block else None,
                    countries=countries, industries=industries,
                    catalog_schemas=catalog_schemas,
                )
                # Rewrite row filter fns with hallucinated column refs — must
                # run before deploy to prevent UNRESOLVED_COLUMN errors.
                autofix_unsafe_row_filters(sql_path if sql_block else None)
                # Add PII tags for untagged columns (BEFORE missing_fgac_policies
                # so the new tags get coverage).
                if args.mode != "genie":
                    autofix_untagged_pii_columns(
                        tfvars_path,
                        ddl_path=out_dir / "ddl" / "_fetched.sql" if out_dir else None,
                        sql_path=sql_path if sql_block else None,
                        classification_source=classification_source,
                        agent_footprint=agent_footprint,
                        authoritative_classification=classification_source is not None,
                    )
                    autofix_tag_policies(tfvars_path, auth_cfg)  # register new PII tag values
                autofix_missing_fgac_policies(tfvars_path, sql_path if sql_block else None)
                if args.mode != "governance":
                    autofix_genie_config_fields(tfvars_path)
                    # CRITICAL: Ensure every configured genie_space has a
                    # genie_space_configs entry. Retry LLM output may drop
                    # space names that the test assertion checks for.
                    autofix_missing_genie_space_entries(tfvars_path, auth_cfg)
                    if target_space_cfg is None:
                        env_tfvars = tfvars_path.parent.parent / "env.auto.tfvars"
                        autofix_acl_groups(
                            tfvars_path,
                            env_tfvars if env_tfvars.exists() else None,
                        )
                if args.mode != "genie":
                    derive_and_finalize_treatments(
                        tfvars_path,
                        native_authoritative=classification_source is not None,
                    )
                    ensure_derived_treatment_functions(
                        tfvars_path, sql_path if sql_block else None,
                    )
                autofix_fgac_policy_count(tfvars_path)
                autofix_canonical_function_names(tfvars_path, sql_path if sql_block else None)
                autofix_invalid_function_refs(tfvars_path, sql_path if sql_block else None)
                autofix_fgac_arg_count_mismatch(tfvars_path, sql_path if sql_block else None)
                autofix_row_filter_column_refs(tfvars_path, sql_path if sql_block else None)
                autofix_function_category_mismatch(tfvars_path, sql_path if sql_block else None)
                # Repair HCL before condition autofixes (same as main path)
                fix_hcl_syntax(tfvars_path)
                autofix_duplicate_column_masks(tfvars_path)
                autofix_forbidden_conditions(tfvars_path)
                autofix_invalid_condition_values(tfvars_path)
                autofix_malformed_conditions(tfvars_path)
                # Deploy overlay-injected fns cross-catalog (multi-catalog support)
                autofix_cross_catalog_function_deployment(tfvars_path, sql_path if sql_block else None)
                # Preserve uncovered assignments for the blocking gate.
                # Final governance strip after retry autofixes
                if args.mode == "governance":
                    _retry_text = tfvars_path.read_text()
                    _retry_cleaned = remove_hcl_top_level_block(_retry_text, "genie_space_configs")
                    if _configured_spaces:
                        _retry_cleaned = strip_multi_space_legacy_genie_keys(_retry_cleaned)
                    if _retry_cleaned != _retry_text:
                        tfvars_path.write_text(_retry_cleaned)
                        print("  [governance mode] Final strip (retry): removed genie_space_configs")
            # Re-check after retry
            semantic_errors, semantic_warnings = post_generate_semantic_check(tfvars_path, auth_cfg, mode=args.mode)
        # Critical errors (empty governance output) should NOT be downgraded
        # to warnings — exit with failure so the outer retry loop can kick in.
        _CRITICAL_PATTERNS = [
            "0 tag_assignments and 0 fgac_policies",
            "SQL output is incomplete",
        ]
        _critical_errors = [
            e for e in (semantic_errors or [])
            if any(p in e for p in _CRITICAL_PATTERNS)
        ]
        _non_critical_errors = [
            e for e in (semantic_errors or [])
            if not any(p in e for p in _CRITICAL_PATTERNS)
        ]
        if _critical_errors:
            print(f"\n  [SEMANTIC CHECK FAILED] Critical errors after {_semantic_retry_count + 1} attempt(s):")
            for err in _critical_errors:
                print(f"    - {err}")
            print(f"  Exiting with failure — LLM produced incomplete output.")
            sys.exit(1)
        all_warnings = (semantic_warnings or []) + _non_critical_errors
        if all_warnings:
            print(f"\n  [SEMANTIC CHECK] Warnings after {_semantic_retry_count + 1} attempt(s):")
            for w in all_warnings:
                print(f"    - {w}")
            print(f"  Proceeding with best effort.")
    return hcl_block, sql_block, sql_path


def _merge_or_bootstrap_spaces(args, auth_cfg: dict, out_dir: Path, tfvars_path: Path, hcl_block,
                               target_space_cfg, space_key: str) -> None:
    """--space: merge into the assembled generated/; full run: bootstrap the per-space dirs."""
    # ── Per-space mode: bootstrap per-space dir, then merge into assembled ──
    if target_space_cfg is not None and space_key:
        # The per-space dir is already out_dir; merge its content into
        # the assembled generated/abac.auto.tfvars one level up.
        assembled_dir = out_dir.parent.parent  # generated/spaces/<key>/../.. = generated/
        merge_script = SCRIPT_DIR / "scripts" / "merge_space_configs.py"
        subprocess.check_call(
            [sys.executable, str(merge_script), str(assembled_dir), space_key]
        )
        # Safety-net autofix on the assembled abac in case the merge
        # introduced any cross-space tag_key inconsistencies.
        assembled_abac_path = assembled_dir / "abac.auto.tfvars"
        if assembled_abac_path.exists():
            assembled_sql_path = assembled_dir / "masking_functions.sql"
            n_canonical_assembled = autofix_canonical_tag_vocabulary(assembled_abac_path)
            if n_canonical_assembled:
                print(f"  Auto-fixed assembled abac: normalized {n_canonical_assembled} tag vocabulary reference(s)")
            n_normalized_assembled = autofix_ambiguous_tag_values(assembled_abac_path)
            if n_normalized_assembled:
                print(f"  Auto-fixed assembled abac: normalized {n_normalized_assembled} ambiguous tag_assignment value(s)")
            n_bad_vals_assembled = autofix_invalid_tag_values(assembled_abac_path)
            if n_bad_vals_assembled:
                print(f"  Auto-fixed assembled abac: removed {n_bad_vals_assembled} tag_assignment(s) with invalid tag_value(s)")
            n_fixed_assembled = autofix_tag_policies(assembled_abac_path, auth_cfg)
            if n_fixed_assembled:
                print(f"  Auto-fixed assembled abac: added {n_fixed_assembled} missing tag_policy value(s)")
            n_undef_assembled = autofix_undefined_tag_refs(assembled_abac_path)
            if n_undef_assembled:
                print(f"  Auto-fixed assembled abac: removed {n_undef_assembled} item(s) referencing undefined tag_key(s)")
            n_repaired_assembled = autofix_missing_fgac_policies(
                assembled_abac_path,
                assembled_sql_path if assembled_sql_path.exists() else None,
            )
            if n_repaired_assembled:
                print(f"  Auto-fixed assembled abac: added {n_repaired_assembled} fgac_policy/ies for uncovered sensitive tags")
            autofix_fgac_policy_count(assembled_abac_path)
            n_fields_assembled = autofix_genie_config_fields(assembled_abac_path)
            if n_fields_assembled:
                print(f"  Auto-fixed assembled abac: added {n_fields_assembled} missing required field(s) in genie_space_configs")
            n_missing_spaces_assembled = autofix_missing_genie_space_entries(assembled_abac_path, auth_cfg)
            if n_missing_spaces_assembled:
                print(f"  Auto-fixed assembled abac: added {n_missing_spaces_assembled} missing genie_space_configs entr(y/ies)")
            n_fn_refs_assembled = autofix_invalid_function_refs(
                assembled_abac_path,
                assembled_sql_path if assembled_sql_path.exists() else None,
            )
            if n_fn_refs_assembled:
                print(f"  Auto-fixed assembled abac: corrected {n_fn_refs_assembled} invalid function reference(s)")
            n_cat_mismatch_assembled = autofix_function_category_mismatch(
                assembled_abac_path,
                assembled_sql_path if assembled_sql_path.exists() else None,
            )
            if n_cat_mismatch_assembled:
                print(f"  Auto-fixed assembled abac: corrected {n_cat_mismatch_assembled} function/category mismatch(es)")
            n_arg_assembled = autofix_fgac_arg_count_mismatch(
                assembled_abac_path,
                assembled_sql_path if assembled_sql_path.exists() else None,
            )
            if n_arg_assembled:
                print(f"  Auto-fixed assembled abac: fixed {n_arg_assembled} function/arg-count mismatch(es)")
            n_bad_col_assembled = autofix_row_filter_column_refs(
                assembled_abac_path,
                assembled_sql_path if assembled_sql_path.exists() else None,
            )
            if n_bad_col_assembled:
                print(f"  Auto-fixed assembled abac: removed {n_bad_col_assembled} row filter(s) with bad column refs")
            # Final HCL syntax pass on assembled config
            fix_hcl_syntax(assembled_abac_path)
            assembled_env_tfvars = assembled_dir.parent / "env.auto.tfvars"
            n_acl_assembled = autofix_acl_groups(
                assembled_abac_path,
                assembled_env_tfvars if assembled_env_tfvars.exists() else None,
            )
            if n_acl_assembled:
                print(
                    "  Derived assembled ACL sidecar for "
                    f"{n_acl_assembled} Genie agent(s)"
                )

    # ── Full generation: bootstrap per-space dirs from the assembled output ─
    elif target_space_cfg is None and not args.space:
        # Re-run syntax fix — autofixes above may have re-introduced
        # missing commas that would cause the bootstrap HCL parse to fail.
        if tfvars_path.exists():
            fix_hcl_syntax(tfvars_path)
        _bootstrap_text = tfvars_path.read_text() if tfvars_path.exists() else hcl_block
        bootstrap_per_space_dirs(out_dir, auth_cfg, _bootstrap_text)


def _restore_reviewed_rules(args, validation_dir: Path, reviewed_rules, prior_function_names,
                            hcl_block, sql_block, ddl_text: str, deterministic_mode: bool) -> None:
    """Keep the reviewed rules of a prior run and prune new masking functions no policy uses."""
    from scripts.merge_space_configs import (
        footprint_from_ddl, keep_reviewed_group_descriptions, keep_reviewed_rules,
        prune_unused_new_functions,
    )

    if reviewed_rules is not None and hcl_block:
        rules_abac = validation_dir / "abac.auto.tfvars"
        try:
            # Reviewed rules for tables/columns gone from this run's DDL are
            # stale. SPACE= and --tables scan only part of the footprint, so
            # there only the scanned tables are checked.
            rule_messages = keep_reviewed_rules(
                reviewed_rules, rules_abac, validation_dir / "masking_functions.sql",
                footprint=footprint_from_ddl(ddl_text),
                partial_footprint=bool(args.space or args.tables),
                allow_changes=args.allow_rule_changes,
            )
        except ValueError as e:
            print(f"ERROR: {e}")
            sys.exit(1)
        for line in rule_messages:
            print(line)
        if rule_messages and not args.allow_rule_changes:
            fix_hcl_syntax(rules_abac)
            if args.mode != "governance":
                # Restored policies feed the derived Genie ACL sidecar.
                rules_env = validation_dir.parent / "env.auto.tfvars"
                autofix_acl_groups(rules_abac, rules_env if rules_env.exists() else None)
        if not args.allow_rule_changes:
            for line in keep_reviewed_group_descriptions(reviewed_rules[0], rules_abac):
                print(line)
        for line in policy_autofix_results(rules_abac, reviewed_rules[0]):
            print(line)

    if sql_block and hcl_block and args.mode != "genie" and not deterministic_mode:
        pruned = prune_unused_new_functions(
            validation_dir / "masking_functions.sql", validation_dir / "abac.auto.tfvars",
            prior_function_names,
        )
        if pruned:
            print(f"  [AUTOFIX] Removed {len(pruned)} new masking function(s) no policy uses: "
                  f"{', '.join(pruned)}")


def _write_deterministic_governance(validation_dir: Path, deterministic_model, ddl_text: str) -> None:
    """Replace every column mask and treatment fact with the deterministic model, and warn."""
    model = deterministic_model
    write_deterministic_model(
        validation_dir / "abac.auto.tfvars",
        validation_dir / "masking_functions.sql",
        model,
    )
    print(f"  Deterministic governance: {len(model.columns)} column(s), "
          f"{len(model.fgac_policies)} polic(y/ies)")
    for column, semantic in model.unmapped:
        print(f"  WARNING: {column} has unmapped class.{semantic}; redacted for every tier "
              "and new access is blocked until it is mapped (make scaffold-treatments)")
    from governance_policies import mixed_override_warning
    for column in model.overridden_mixed:
        print(f"  WARNING: {mixed_override_warning(column)}")
    # Warning-only name/comment heuristic; generated values stay unchanged.
    from governance_policies import column_comments_from_ddl, free_text_partial_columns
    advisory = free_text_partial_columns(
        model.columns,
        column_comments_from_ddl(ddl_text),
    )
    for column in advisory:
        print(f"  WARNING: {column} is a STRING column whose name/comment suggests free text, but it "
              "keeps a partial mask; partial-tier readers may see a fragment. Review column_overrides / "
              "treatment_versions and use the redact treatment when fragments are unsafe.")


def _validate_and_promote(args, validation_dir: Path, hcl_block, sql_block, sql_path, tfvars_path,
                          response_path, countries, industries, target_space_cfg, space_key: str,
                          deterministic_mode: bool) -> None:
    """Validate the draft (exit 1 on errors) and, with --promote, split it into the env layers."""
    # Genie mode: skip validation — the output intentionally has no groups/ABAC sections
    # and validate_abac.py would incorrectly report "groups is missing".
    # Governance mode + full mode: validate when both HCL and SQL blocks are present.
    _can_validate = hcl_block and sql_block and args.mode != "genie"
    if _can_validate and not args.skip_validation:
        # Final HCL syntax repair — autofixes may have re-introduced issues
        # (e.g. missing commas between objects added by autofix_missing_fgac_policies).
        _final_tfvars = validation_dir / "abac.auto.tfvars"
        if _final_tfvars.exists():
            # Clean stray commas left by policy/assignment removals
            _ft = _final_tfvars.read_text()
            _ft_cleaned = re.sub(r'^\s*,\s*$', '', _ft, flags=re.MULTILINE)
            _ft_cleaned = re.sub(r',([ \t]*,)+', ',', _ft_cleaned)
            _ft_cleaned = re.sub(r'(?<![}"\']),([ \t]*\])', r'\1', _ft_cleaned)
            if _ft_cleaned != _ft:
                _final_tfvars.write_text(_ft_cleaned)
            fix_hcl_syntax(_final_tfvars)
        passed = run_validation(validation_dir, countries=countries, industries=industries)
        if not passed:
            print("\n  Validation found errors. Review the output above and fix before running terraform apply.")
            sys.exit(1)

        if args.promote and passed:  # type: ignore[possibly-unbound]
            if WORK_DIR.name in {"account", "data_access"}:
                print("\n  [SKIP] --promote requires a workspace env directory (e.g. envs/dev).")
            elif target_space_cfg is not None and space_key:
                print("\n  [SKIP] --promote is not supported with --space. Run make apply after reviewing.")
            else:
                split_script = SCRIPT_DIR / "scripts" / "split_abac_config.py"
                account_path = WORK_DIR.parent / "account" / "abac.auto.tfvars"
                data_access_dir = WORK_DIR / "data_access"
                data_access_dir.mkdir(parents=True, exist_ok=True)
                workspace_path = WORK_DIR / "abac.auto.tfvars"
                subprocess.check_call(
                    [
                        sys.executable,
                        str(split_script),
                        str(tfvars_path),
                        str(account_path),
                        str(data_access_dir / "abac.auto.tfvars"),
                        str(workspace_path),
                    ]
                )
                if sql_block:
                    shutil.copy2(sql_path, data_access_dir / "masking_functions.sql")
                print(
                    "\n  Promoted into shared account + env-scoped data_access + workspace configs."
                )
    elif not deterministic_mode and (not hcl_block or (not sql_block and args.mode == "full")):
        print("\n  [ERROR] Could not extract both code blocks from LLM response.")
        print(f"  Review {response_path} and manually extract the files.")
        sys.exit(1)


def _print_done(args, auth_cfg: dict, out_dir: Path, hcl_block, sql_block, space_key: str,
                champion_flow: bool, deterministic_mode: bool) -> None:
    """The closing banner and next steps."""
    print("\n" + "=" * 60)
    print("  Done!")
    if hcl_block:
        if args.promote:
            env_name = WORK_DIR.name
            env_suffix = f" ENV={env_name}" if env_name != "dev" else ""
            print("  Files promoted into the current env workspace. Next step:")
            print(f"    make apply{env_suffix}   (or: terraform init && terraform apply -parallelism=1)")
        elif args.space:
            env_name = WORK_DIR.name
            env_suffix = f" ENV={env_name}" if env_name != "dev" else ""
            assembled_dir = out_dir.parent.parent
            print(f"  Per-space output: {out_dir.resolve()}")
            print(f"  Merged into:      {(assembled_dir / 'abac.auto.tfvars').resolve()}")
            print("  Next steps:")
            print(f"    1. Review generated/spaces/{space_key}/abac.auto.tfvars  (space-specific draft)")
            print(f"    2. Review generated/abac.auto.tfvars  (assembled — what apply uses)")
            print(f"    3. make validate-generated{env_suffix}")
            print(f"    4. make apply{env_suffix}")
        else:
            try:
                role_result = subprocess.run(
                    [sys.executable, str(SCRIPT_DIR / "scripts" / "release_gate.py"), "env-role",
                     "--env-dir", str(WORK_DIR), "--env", WORK_DIR.name],
                    text=True, capture_output=True,
                )
            except OSError:
                role_result = None
            role = role_result.stdout.strip() if role_result and role_result.returncode == 0 else ""
            if role not in {"promoted", "rehearse", "legacy"}:
                print(f"  Next steps: review the generated files, then run make setup ENV={WORK_DIR.name} "
                      "for role-aware commands.")
            else:
                for line in generate_next_steps(
                    out_dir.resolve(), args.mode, WORK_DIR.name,
                    has_sql=bool(sql_block), champion_flow=champion_flow,
                    tuning=not deterministic_mode,
                    source_env=str(auth_cfg.get("promote_from") or "dev"),
                    promoted=role == "promoted",
                    commit_offer=_commit_offered(WORK_DIR),
                ):
                    print(line)
    print("=" * 60)


if __name__ == "__main__":
    main()
