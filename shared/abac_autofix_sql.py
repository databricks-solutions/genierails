"""Masking-SQL autofixes: function-name parsing, unsafe row filters, bodyless
functions, overlay function injection and cross-catalog deployment.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path

from abac_overlays import COUNTRIES_DIR, INDUSTRIES_DIR


def _parse_sql_function_names(sql_path: Path | None) -> set[str]:
    if not sql_path or not sql_path.exists():
        return set()
    text = sql_path.read_text()
    pattern = re.compile(
        r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+"
        r"(?:[\w]+\.[\w]+\.)?"
        r"([\w]+)\s*\(",
        re.IGNORECASE,
    )
    return {m.group(1) for m in pattern.finditer(text)}


def _parse_sql_functions_by_schema(sql_path: Path | None) -> dict[tuple[str, str], set[str]]:
    """Parse SQL file and return {(catalog, schema): {function_names}} mapping."""
    if not sql_path or not sql_path.exists():
        return {}
    text = sql_path.read_text()
    result: dict[tuple[str, str], set[str]] = {}
    catalog, schema = None, None
    for raw_stmt in re.split(r";\s*(?:--[^\n]*)?\n", text):
        lines = [
            line for line in raw_stmt.split("\n")
            if line.strip() and not line.strip().startswith("--")
        ]
        stmt = "\n".join(lines).strip()
        if not stmt:
            continue
        m = re.match(r"USE\s+CATALOG\s+(\S+)", stmt, re.IGNORECASE)
        if m:
            catalog = m.group(1)
            continue
        m = re.match(r"USE\s+SCHEMA\s+(\S+)", stmt, re.IGNORECASE)
        if m:
            schema = m.group(1)
            continue
        fn_m = re.search(
            r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+"
            r"(?:[\w]+\.[\w]+\.)?([\w]+)\s*\(",
            stmt, re.IGNORECASE,
        )
        if fn_m and catalog and schema:
            result.setdefault((catalog, schema), set()).add(fn_m.group(1))
    return result


def autofix_unsafe_row_filters(sql_path: Path) -> int:
    """Rewrite row filter functions that reference column names to use only group-based access.

    The LLM sometimes generates row filters like:
        RETURN aml_flag = 'CLEAR' OR is_account_group_member('Compliance_Officer')
    where 'aml_flag' is a hallucinated column. These break at apply time with
    UNRESOLVED_COLUMN errors.

    Safe row filters use only is_account_group_member() and current_user() — no
    column references. This autofix detects column-referencing row filters and
    rewrites them to keep only the is_account_group_member() calls.

    Returns the number of functions rewritten.
    """
    if not sql_path or not sql_path.exists():
        return 0

    text = sql_path.read_text()
    rewritten = 0

    # Match zero-arg RETURNS BOOLEAN functions (row filters)
    pattern = re.compile(
        r"(CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(\S+)\s*\(\s*\)\s*"
        r"RETURNS\s+BOOLEAN\s*"
        r"(?:COMMENT\s+'[^']*'\s*)?"
        r"RETURN\s+)(.*?)(?=;\s*$|\s*;?\s*(?:CREATE\s|$))",
        re.IGNORECASE | re.DOTALL | re.MULTILINE,
    )

    def _rewrite_body(match: re.Match) -> str:
        prefix = match.group(1)
        fn_name = match.group(2).split(".")[-1]
        body = match.group(3).strip().rstrip(";")

        # Extract is_account_group_member('...') calls
        group_calls = re.findall(
            r"is_account_group_member\s*\(\s*'[^']+'\s*\)",
            body, re.IGNORECASE,
        )

        # Check if body has bare identifiers that could be column references.
        # Strip string literals and function calls to isolate bare identifiers.
        body_clean = re.sub(r"'[^']*'", "", body)  # remove string literals
        body_clean = re.sub(r"is_account_group_member\s*\([^)]*\)", "", body_clean, flags=re.IGNORECASE)
        body_clean = re.sub(r"current_user\s*\(\s*\)", "", body_clean, flags=re.IGNORECASE)

        # What's left should be only SQL keywords and operators
        safe_tokens = {
            "return", "case", "when", "then", "else", "end", "and", "or", "not",
            "true", "false", "null", "is", "",
        }
        remaining = re.findall(r"\b([a-z][a-z0-9_]*)\b", body_clean.lower())
        unsafe = [t for t in remaining if t not in safe_tokens]

        if not unsafe:
            # Body is safe — no column references
            return match.group(0)

        nonlocal rewritten
        rewritten += 1

        if group_calls:
            # Has group-based fallback — keep those, drop column refs
            new_body = " OR ".join(group_calls)
            print(f"  [AUTOFIX] Rewrote row filter '{fn_name}': removed column reference(s) "
                  f"{unsafe[:3]}, keeping group-based access only")
        else:
            # No group-based fallback — replace with TRUE (permissive no-op).
            # TRUE means "no filter applied" at query time. The row filter policy
            # still exists but has no effect. Safer than leaving the unresolved
            # column reference which causes UNRESOLVED_COLUMN at deploy time.
            new_body = "TRUE"
            print(f"  [AUTOFIX] Replaced row filter '{fn_name}' body with TRUE "
                  f"(had unresolved column reference(s) {unsafe[:3]} and no group fallback)")
        return f"{prefix}{new_body};"

    new_text = pattern.sub(_rewrite_body, text)
    if rewritten:
        sql_path.write_text(new_text)

    return rewritten


def autofix_remove_bodyless_functions(sql_path: Path) -> int:
    """Remove CREATE FUNCTION statements that lack a body (no RETURN clause).

    The LLM occasionally emits a function header followed only by a semicolon —
    e.g. ``CREATE OR REPLACE FUNCTION filter_aml_compliance(aml_flag BOOLEAN);``.
    Databricks rejects these at deploy time with "SQL functions should have a
    function definition" and the entire deploy fails. Strip them so any overlay
    injection (or simple removal) can recover.

    Detection: a CREATE FUNCTION statement is "bodyless" if, after stripping
    line and block comments, it contains no standalone ``RETURN`` keyword.
    ``RETURNS`` (the type declaration) is excluded by the word boundary —
    ``\\bRETURN\\b`` does not match ``RETURNS`` because ``S`` is a word char.
    """
    if not sql_path or not sql_path.exists():
        return 0

    sql_text = sql_path.read_text()

    # Split into (statement, separator) pairs using the same separator pattern
    # as deploy_masking_functions.parse_sql_blocks. The capture group preserves
    # the original separators so unaffected text stays byte-identical.
    parts = re.split(r"(;\s*(?:--[^\n]*)?\n)", sql_text)

    out: list[str] = []
    removed: list[str] = []
    i = 0
    while i < len(parts):
        stmt = parts[i]
        sep = parts[i + 1] if i + 1 < len(parts) else ""

        m = re.search(
            r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\S+\.)*(\w+)\s*\(",
            stmt, re.IGNORECASE,
        )
        if m:
            cleaned = re.sub(r"--[^\n]*", "", stmt)
            cleaned = re.sub(r"/\*.*?\*/", "", cleaned, flags=re.DOTALL)
            if not re.search(r"\bRETURN\b", cleaned, re.IGNORECASE):
                removed.append(m.group(1))
                i += 2
                continue

        out.append(stmt)
        out.append(sep)
        i += 2

    if removed:
        for name in removed:
            print(f"  [AUTOFIX] Removed bodyless function '{name}' from masking_functions.sql")
        sql_path.write_text("".join(out))

    return len(removed)


def autofix_inject_overlay_functions(
    sql_path: Path,
    countries: list[str] | None = None,
    industries: list[str] | None = None,
    catalog_schemas: list[tuple[str, str]] | None = None,
) -> int:
    """Inject overlay-provided masking functions missing from the LLM's SQL output.

    Country and industry overlays define complete SQL function bodies. When the
    LLM omits these functions, inject them deterministically from the YAML source.
    This ensures overlay-specific masking (e.g., mask_tfn, mask_medicare) is always
    available regardless of LLM non-determinism.

    Returns the number of functions injected.
    """
    if not sql_path or not sql_path.exists():
        return 0
    if not countries and not industries:
        return 0

    import yaml

    # Collect overlay function definitions
    overlay_fns: dict[str, dict] = {}  # name -> {signature, body, comment}
    for source_dir, codes in [(COUNTRIES_DIR, countries or []), (INDUSTRIES_DIR, industries or [])]:
        for code in codes:
            yaml_path = source_dir / f"{code.strip().upper() if source_dir == COUNTRIES_DIR else code.strip().lower()}.yaml"
            if not yaml_path.exists():
                continue
            with open(yaml_path) as f:
                data = yaml.safe_load(f)
            for fn in data.get("masking_functions", []):
                name = fn.get("name", "")
                sig = fn.get("signature", "")
                body = fn.get("body", "")
                comment = fn.get("comment", "")
                if name and sig and body:
                    overlay_fns[name] = {"signature": sig, "body": body, "comment": comment}

    if not overlay_fns:
        return 0

    # Check which functions are already in the SQL file
    sql_text = sql_path.read_text()
    existing = set(re.findall(
        r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\S+\.)*(\w+)\s*\(",
        sql_text, re.IGNORECASE,
    ))

    # Also check arg counts of existing functions — if the LLM generated a
    # function with the wrong number of arguments (e.g. 2-arg mask_amount_rounded
    # instead of 1-arg), the overlay's correct version should override it.
    try:
        from validate_abac import parse_sql_function_arg_counts
        existing_arg_counts = parse_sql_function_arg_counts(sql_path)
    except Exception:
        existing_arg_counts = {}

    # Overlay functions that return non-STRING types (DECIMAL, DATE, BOOLEAN)
    # are type-critical — the return type must exactly match the column type.
    # Always override the LLM's version for these, since the LLM often gets
    # the return type wrong (e.g. RETURNS STRING instead of RETURNS DECIMAL).
    _NON_STRING_RETURNS = re.compile(
        r"RETURNS\s+(DECIMAL|DATE|TIMESTAMP|BOOLEAN|INT|BIGINT|DOUBLE|FLOAT)",
        re.IGNORECASE,
    )

    missing = {}
    for name, defn in overlay_fns.items():
        if name not in existing:
            missing[name] = defn
        else:
            overlay_sig = defn.get("signature", "")
            # Always override for type-critical functions (non-STRING return)
            if _NON_STRING_RETURNS.search(overlay_sig):
                missing[name] = defn
            elif name in existing_arg_counts:
                # For STRING functions, only override if arg count is wrong
                overlay_args = overlay_sig.split("(", 1)[-1].rsplit(")", 1)[0].strip()
                overlay_arg_count = len([a for a in overlay_args.split(",") if a.strip()]) if overlay_args else 0
                if existing_arg_counts[name] != overlay_arg_count:
                    missing[name] = defn

    if not missing:
        return 0

    # Determine the catalog.schema for the injected functions
    # Prefer the explicit catalog_schemas from env config (authoritative),
    # fall back to parsing the SQL file's USE CATALOG/USE SCHEMA blocks.
    if catalog_schemas:
        target_catalog, target_schema = catalog_schemas[0]
    else:
        schema_match = re.search(r"USE CATALOG\s+(\S+).*?USE SCHEMA\s+(\S+)", sql_text, re.IGNORECASE | re.DOTALL)
        if schema_match:
            target_catalog = schema_match.group(1).rstrip(";")
            target_schema = schema_match.group(2).rstrip(";")
        else:
            return 0  # can't determine where to put functions

    # Inject missing functions at the end of the SQL file with explicit catalog/schema context
    injected = [
        f"\n-- === Overlay functions injected (LLM omitted these) ===\n"
        f"USE CATALOG {target_catalog};\n"
        f"USE SCHEMA {target_schema};\n"
    ]
    for name, defn in sorted(missing.items()):
        fn_sql = (
            f"\n-- Injected from overlay (LLM omitted this function)\n"
            f"CREATE OR REPLACE FUNCTION {defn['signature']}\n"
        )
        if defn["comment"]:
            fn_sql += f"COMMENT '{defn['comment']}'\n"
        fn_sql += f"RETURN {defn['body'].rstrip().rstrip(';')};\n"
        injected.append(fn_sql)
        print(f"  [AUTOFIX] Injected overlay function '{name}' into masking_functions.sql")

    if injected:
        sql_text = sql_text.rstrip() + "\n" + "\n".join(injected) + "\n"
        sql_path.write_text(sql_text)

    return len(injected)


def autofix_cross_catalog_function_deployment(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Ensure masking functions are deployed to all catalog.schema pairs referenced in FGAC policies.

    When the LLM generates FGAC policies for multiple catalogs but only defines
    masking functions under one catalog's USE CATALOG/USE SCHEMA block, the
    functions won't be deployed to the other catalog. This autofix duplicates
    function definitions to all required catalog.schema pairs.

    Returns the number of function definitions added.
    """
    if not sql_path or not sql_path.exists() or not tfvars_path.exists():
        return 0
    try:
        import hcl2
        cfg = hcl2.loads(tfvars_path.read_text())
    except Exception:
        return 0

    policies = cfg.get("fgac_policies", []) or []
    if not policies:
        return 0

    # Collect (catalog, schema, function_name) triples from policies
    needed: dict[tuple[str, str], set[str]] = {}  # (cat, sch) -> {fn_names}
    for p in policies:
        fn = p.get("function_name", "")
        fn_cat = p.get("function_catalog", "")
        fn_sch = p.get("function_schema", "")
        if fn and fn_cat and fn_sch:
            needed.setdefault((fn_cat, fn_sch), set()).add(fn)

    if not needed:
        return 0

    sql_text = sql_path.read_text()

    # Parse which functions exist in which schema
    functions_by_schema = _parse_sql_functions_by_schema(sql_path)

    # Find schemas where functions are needed but missing
    added = 0
    for (cat, sch), fn_names in needed.items():
        existing = functions_by_schema.get((cat, sch), set())
        missing = fn_names - existing
        if not missing:
            continue

        # Find function definitions from other schemas to copy
        fn_bodies: dict[str, str] = {}
        for fn_name in missing:
            for (src_cat, src_sch), src_fns in functions_by_schema.items():
                if fn_name in src_fns:
                    # Extract the function definition from the SQL
                    pattern = re.compile(
                        rf"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+{re.escape(fn_name)}\s*\(.*?\).*?;"
                        , re.IGNORECASE | re.DOTALL,
                    )
                    m = pattern.search(sql_text)
                    if m:
                        fn_bodies[fn_name] = m.group(0)
                    break

        if not fn_bodies:
            continue

        # Append a new catalog/schema section with the missing functions
        section = f"\n-- === {cat}.{sch} functions (auto-deployed for cross-catalog FGAC policies) ===\n"
        section += f"USE CATALOG {cat};\nUSE SCHEMA {sch};\n\n"
        for fn_name, body in sorted(fn_bodies.items()):
            section += body + "\n\n"
            added += 1
            print(f"  [AUTOFIX] Deployed '{fn_name}' to {cat}.{sch} (cross-catalog FGAC policy)")

        sql_text = sql_text.rstrip() + "\n" + section
        sql_path.write_text(sql_text)

    return added
