"""FGAC policy autofixes for a model draft: missing policies, canonical function
names, row-filter column refs, duplicate masks and invalid or malformed
conditions.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path

from hcl_text import _cleanup_stray_commas, _find_brace_blocks, _find_bracket_section
from abac_autofix_sql import _parse_sql_function_names


def autofix_missing_fgac_policies(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Add fgac_policies for uncovered non-public tag assignments when possible."""
    try:
        import hcl2  # type: ignore
    except ImportError:
        return 0

    text = tfvars_path.read_text()
    try:
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies", []) or []
    assignments = cfg.get("tag_assignments", []) or []
    groups = list((cfg.get("groups") or {}).keys())
    if not assignments:
        return 0

    available_functions = _parse_sql_function_names(sql_path)

    # Parse arg counts so _infer_function can filter by policy-type compat.
    fn_arg_counts: dict[str, int] = {}
    if sql_path and sql_path.exists():
        try:
            from validate_abac import parse_sql_function_arg_counts
            fn_arg_counts = parse_sql_function_arg_counts(sql_path)
        except Exception:
            pass

    def _extract_tag_refs(condition: str) -> tuple[list[tuple[str, str]], list[str]]:
        value_refs = re.findall(r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", condition or "")
        key_refs = re.findall(r"hasTag\(\s*'([^']+)'\s*\)", condition or "")
        return value_refs, key_refs

    def _condition_matches_tags(condition: str, tags: dict[str, set[str]]) -> bool:
        if not condition:
            return True
        expr = condition

        def repl_value(match: re.Match) -> str:
            key, value = match.group(1), match.group(2)
            return str(value in tags.get(key, set()))

        def repl_key(match: re.Match) -> str:
            key = match.group(1)
            return str(key in tags and bool(tags[key]))

        expr = re.sub(r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", repl_value, expr)
        expr = re.sub(r"hasTag\(\s*'([^']+)'\s*\)", repl_key, expr)
        expr = re.sub(r"\bAND\b", " and ", expr)
        expr = re.sub(r"\bOR\b", " or ", expr)
        if re.search(r"[^()\sA-Za-z]", expr):
            return False
        try:
            return bool(eval(expr, {"__builtins__": {}}, {}))
        except Exception:
            return False

    def _entity_table_name(entity_type: str, entity_name: str) -> str:
        if entity_type == "tables":
            return entity_name
        if entity_type == "columns":
            return ".".join(entity_name.split(".")[:3])
        return ""

    def _value_requires_coverage(tag_value: str) -> bool:
        return tag_value.strip().lower() not in {"public", "general", "exact"}

    def _assignment_priority(assignment: dict) -> int:
        etype = assignment.get("entity_type", "")
        ename = assignment.get("entity_name", "")
        tkey = assignment.get("tag_key", "")
        tval = assignment.get("tag_value", "")
        blob = f"{ename} {tkey} {tval}".lower()
        if etype == "tables":
            if any(tok in blob for tok in ("aml", "hipaa", "pci", "compliance", "audit")):
                return 85
            return 50
        if any(tok in blob for tok in ("ssn", "mrn", "cvv", "pan", "government", "token", "secret")):
            return 100
        if any(tok in blob for tok in ("card_number", "credit_card", "iban", "account_number")):
            return 95
        if any(tok in blob for tok in ("address", "birth", "dob", "date_of_birth")):
            return 80
        if any(tok in blob for tok in ("email", "phone", "name")):
            return 70
        if any(tok in blob for tok in ("amount", "balance", "limit", "rounded")):
            return 20
        return 40

    def _normalize_name_component(value: str) -> str:
        return re.sub(r"_+", "_", re.sub(r"[^a-z0-9]+", "_", value.lower())).strip("_")

    def _format_string_list(values: list[str]) -> str:
        return "[" + ", ".join(f'"{v}"' for v in values) + "]"

    def _policy_block(policy: dict) -> str:
        lines = ["  {"]
        ordered_keys = [
            "name",
            "policy_type",
            "catalog",
            "to_principals",
            "except_principals",
            "comment",
            "match_condition",
            "when_condition",
            "match_alias",
            "function_name",
            "function_catalog",
            "function_schema",
        ]
        for key in ordered_keys:
            if key not in policy or policy[key] in (None, "", []):
                continue
            value = policy[key]
            rendered = _format_string_list(value) if isinstance(value, list) else f'"{value}"'
            lines.append(f"    {key:<16} = {rendered}")
        lines.append("  }")
        return "\n".join(lines)

    def _infer_function(assignment: dict) -> str | None:
        ename = assignment.get("entity_name", "").lower()
        tkey = assignment.get("tag_key", "").lower()
        tval = assignment.get("tag_value", "").lower()
        blob = f"{ename} {tkey} {tval}"
        is_table = assignment.get("entity_type") == "tables"
        # Column masks need 1-arg functions; row filters need 0-arg functions.
        expected_args = 0 if is_table else 1

        def _arg_count_ok(fn_name: str) -> bool:
            """Return True if the function's arg count matches the policy type."""
            if fn_name not in fn_arg_counts:
                return True  # unknown — allow (other autofixes will catch)
            return fn_arg_counts[fn_name] == expected_args

        preferred: list[str] = []
        if is_table:
            if any(tok in blob for tok in ("pci", "card")):
                preferred.extend([
                    "filter_pci_authorized", "filter_pci_compliance_only",
                    "filter_pci_only", "filter_compliance_only",
                ])
            if any(tok in blob for tok in ("aml", "hipaa", "compliance", "audit")):
                preferred.extend([
                    "filter_compliance_only", "filter_hipaa_compliance",
                    "filter_aml_compliance", "filter_aml_only",
                ])
            if any(tok in blob for tok in ("phi", "hipaa", "clinical", "patient")):
                preferred.extend([
                    "filter_hipaa_compliance", "filter_phi_only",
                    "filter_clinical_only", "filter_compliance_only",
                ])
            if any(tok in blob for tok in ("pii", "personal")):
                preferred.extend(["filter_pii_authorized", "filter_compliance_only"])
        else:
            if any(tok in blob for tok in ("ssn", "social_security")):
                preferred.append("mask_ssn")
            if "email" in blob:
                preferred.append("mask_email")
            if "phone" in blob or "mobile" in blob:
                preferred.append("mask_phone")
            if "name" in blob:
                preferred.extend(["mask_full_name", "mask_pii_partial"])
            if "address" in blob:
                preferred.extend(["mask_redact", "mask_pii_partial"])
            if any(tok in blob for tok in ("birth", "dob", "date_of_birth")):
                preferred.append("mask_date_to_year")
            if "cvv" in blob:
                preferred.append("mask_redact")
            if any(tok in blob for tok in ("card_number", "credit_card", "pci")):
                if "last4" in blob:
                    preferred.extend(["mask_credit_card_last4", "mask_credit_card_full"])
                else:
                    preferred.extend(["mask_credit_card_full", "mask_credit_card_last4"])
            if any(tok in blob for tok in (
                "amount", "balance", "limit", "rounded", "salary", "wage", "compensation"
            )):
                preferred.append("mask_amount_rounded")
            if "diagnosis" in blob:
                preferred.append("mask_diagnosis_code")
            if any(tok in blob for tok in ("note", "notes", "desc", "description")):
                preferred.append("mask_redact")
        # Only add generic masking fallbacks for column-level assignments.
        # Row filter functions must take 0 arguments; masking functions take 1.
        # IMPORTANT: mask_redact returns STRING — never use it for columns tagged
        # with non-STRING values (amounts/dates).  These need type-specific masks.
        is_numeric_or_date = any(tok in blob for tok in (
            "amount", "balance", "credit_limit", "rounded", "price", "cost",
            "salary", "wage", "compensation",
            "dob", "birth", "date_of_birth", "opened_date", "expiry",
        ))
        if not is_table:
            if not is_numeric_or_date:
                preferred.extend(["mask_redact", "mask_nullify", "mask_pii_partial"])
        for fn in preferred:
            if (not available_functions or fn in available_functions) and _arg_count_ok(fn):
                return fn
        # Last-resort: pick any available function of the right type from the SQL
        # file. Use semantic matching (token overlap with tag_value) to avoid
        # picking arbitrary alphabetical first (which caused mask_abn to be
        # chosen for every uncategorized string column when ANZ overlay is loaded).
        # Skip last-resort for numeric/date columns — a wrong-type function is
        # worse than no policy (the blocking coverage gate will surface the gap).
        if available_functions and not is_numeric_or_date:
            # Extract semantic tokens from the tag value (strip common prefixes)
            tv_norm = tval.replace("masked_", "").replace("redacted_", "")
            tv_tokens = set(t for t in tv_norm.split("_") if t)

            def _score_fn(fn: str, fn_prefix: str) -> int:
                fn_tokens = set(fn.replace(fn_prefix, "", 1).split("_"))
                return len(fn_tokens & tv_tokens)

            if is_table:
                filter_fns = [f for f in available_functions if f.startswith("filter_") and _arg_count_ok(f)]
                if filter_fns:
                    ranked = sorted(filter_fns, key=lambda f: (-_score_fn(f, "filter_"), f))
                    if _score_fn(ranked[0], "filter_") > 0:
                        return ranked[0]
                    # No semantic match — don't pick random filter (would cause
                    # category mismatch at query time). Return None so the tag
                    # stays uncovered and is rejected by the coverage gate.
            else:
                mask_fns = [f for f in available_functions if f.startswith("mask_") and _arg_count_ok(f)]
                if mask_fns:
                    ranked = sorted(mask_fns, key=lambda f: (-_score_fn(f, "mask_"), f))
                    if _score_fn(ranked[0], "mask_") > 0:
                        return ranked[0]
                    # No semantic match — don't pick random mask (would cause
                    # category mismatch at query time).
        return None

    def _policy_matches_assignment(
        policy: dict,
        assignment: dict,
        entity_tags: dict[tuple[str, str], dict[str, set[str]]],
    ) -> bool:
        policy_catalog = policy.get("catalog", "") or policy.get("function_catalog", "")
        entity_name = assignment.get("entity_name", "")
        entity_type = assignment.get("entity_type", "")
        entity_catalog = entity_name.split(".")[0] if entity_name else ""
        if policy_catalog and entity_catalog and policy_catalog != entity_catalog:
            return False
        table_name = _entity_table_name(entity_type, entity_name)
        table_tags = entity_tags.get(("tables", table_name), {})
        if entity_type == "columns":
            if policy.get("policy_type") != "POLICY_TYPE_COLUMN_MASK":
                return False
            column_tags = entity_tags.get(("columns", entity_name), {})
            if not _condition_matches_tags(policy.get("match_condition", ""), column_tags):
                return False
            return _condition_matches_tags(policy.get("when_condition", ""), table_tags)
        if entity_type == "tables":
            when_condition = policy.get("when_condition", "")
            if not when_condition:
                return False
            return _condition_matches_tags(when_condition, table_tags)
        return False

    def _find_template_policy(catalog: str, policy_type: str, tag_key: str) -> dict | None:
        same_catalog = [
            p for p in policies
            if (p.get("catalog", "") or p.get("function_catalog", "")) == catalog
            and p.get("policy_type") == policy_type
        ]
        for p in same_catalog:
            value_refs, key_refs = _extract_tag_refs(
                (p.get("match_condition") or "") + " " + (p.get("when_condition") or "")
            )
            if any(key == tag_key for key, _ in value_refs) or tag_key in key_refs:
                return p
        return same_catalog[0] if same_catalog else None

    entity_tags: dict[tuple[str, str], dict[str, set[str]]] = {}
    for ta in assignments:
        etype = ta.get("entity_type", "")
        ename = ta.get("entity_name", "")
        tkey = ta.get("tag_key", "")
        tval = ta.get("tag_value", "")
        if not (etype and ename and tkey and tval):
            continue
        per_entity = entity_tags.setdefault((etype, ename), {})
        per_entity.setdefault(tkey, set()).add(tval)

    existing_names = {p.get("name", "") for p in policies if p.get("name")}
    uncovered = [
        ta for ta in assignments
        if _value_requires_coverage(ta.get("tag_value", ""))
        and not any(_policy_matches_assignment(p, ta, entity_tags) for p in policies)
    ]
    uncovered.sort(key=_assignment_priority, reverse=True)

    new_policies: list[dict] = []
    for ta in uncovered:
        entity_type = ta.get("entity_type", "")
        entity_name = ta.get("entity_name", "")
        tag_key = ta.get("tag_key", "")
        tag_value = ta.get("tag_value", "")
        if not (entity_type and entity_name and tag_key and tag_value):
            continue
        catalog, schema = entity_name.split(".")[:2]
        policy_type = "POLICY_TYPE_ROW_FILTER" if entity_type == "tables" else "POLICY_TYPE_COLUMN_MASK"
        fn = _infer_function(ta)
        if not fn:
            continue
        template = _find_template_policy(catalog, policy_type, tag_key)
        if template:
            to_principals = list(template.get("to_principals", []) or [])
            except_principals = list(template.get("except_principals", []) or [])
        else:
            admin_like = [g for g in groups if re.search(r"admin|compliance|authorized", g, re.IGNORECASE)]
            non_admin = [g for g in groups if g not in admin_like]
            # Fall back to "account users" when no groups are available (e.g.
            # per-space tfvars files where groups aren't declared).
            to_principals = non_admin or groups[:1] or ["account users"]
            except_principals = []

        action = "filter" if policy_type == "POLICY_TYPE_ROW_FILTER" else "mask"
        base_name = _normalize_name_component(f"auto_{action}_{catalog}_{tag_key}_{tag_value}")
        name = base_name
        suffix = 2
        while name in existing_names:
            name = f"{base_name}_{suffix}"
            suffix += 1
        existing_names.add(name)

        policy = {
            "name": name,
            "policy_type": policy_type,
            "catalog": catalog,
            "to_principals": to_principals,
            "comment": f"Auto-repaired coverage for {entity_name} ({tag_key} = '{tag_value}')",
            "function_name": fn,
            "function_catalog": catalog,
            "function_schema": schema,
        }
        if except_principals:
            policy["except_principals"] = except_principals
        if policy_type == "POLICY_TYPE_COLUMN_MASK":
            policy["match_condition"] = f"hasTagValue('{tag_key}', '{tag_value}')"
            policy["match_alias"] = _normalize_name_component(f"{tag_key}_{tag_value}")[:60]
        else:
            policy["when_condition"] = f"hasTagValue('{tag_key}', '{tag_value}')"

        new_policies.append(policy)
        policies.append(policy)

    if not new_policies:
        return 0

    section = _find_bracket_section(text, "fgac_policies")
    if section is None:
        return 0
    sec_start, sec_end = section
    section_text = text[sec_start:sec_end]
    trimmed = section_text.rstrip()
    blocks_text = ",\n".join(_policy_block(p) for p in new_policies)
    if trimmed.strip():
        separator = "\n" if trimmed.endswith(",") else ",\n"
        new_section_text = trimmed + separator + blocks_text + "\n"
    else:
        new_section_text = "\n" + blocks_text + "\n"
    text = text[:sec_start] + new_section_text + text[sec_end:]
    tfvars_path.write_text(text)

    for p in new_policies:
        print(
            f"  [AUTOFIX] Added fgac_policy '{p['name']}' for "
            f"{p.get('match_condition') or p.get('when_condition')}"
        )
    return len(new_policies)


_GENERIC_FUNCTION_PREFS = ["mask_pii_partial", "mask_redact", "mask_nullify", "mask_hash"]
_GENERIC_SAFE_FUNCTIONS = {"mask_pii_partial", "mask_redact", "mask_nullify", "mask_hash"}
_FUNCTION_EXPECTED_CATEGORIES = {
    "mask_email": {"email"},
    "mask_phone": {"phone"},
    "mask_ssn": {"ssn"},
    "mask_full_name": {"name", "customer_pii", "customer_profile"},
    "mask_credit_card_full": {"card"},
    "mask_credit_card_last4": {"card"},
    "mask_amount_rounded": {"amount"},
    "mask_date_to_year": {"date"},
    "mask_timestamp_to_day": {"date"},
    # India-specific (IN overlay)
    "mask_aadhaar": {"government_id"},
    "mask_pan_india": {"government_id", "card", "payment_card"},
    # ANZ-specific
    "mask_tfn": {"government_id"},
    "mask_medicare": {"government_id"},
    "mask_bsb": {"financial_id"},
    # SEA-specific (SG/MY)
    "mask_nric": {"government_id"},
    "mask_fin": {"government_id"},
    "mask_mykad": {"government_id"},
    "mask_tin_my": {"government_id"},
    "mask_uen": {"business_id"},
    "mask_ssm": {"business_id"},
    "mask_epf": {"financial_id"},
    # SEA-specific (TH/ID/PH/VN)
    "mask_thai_id": {"government_id"},
    "mask_nik": {"government_id"},
    "mask_npwp": {"government_id"},
    "mask_bpjs": {"financial_id"},
    "mask_philsys": {"government_id"},
    "mask_tin_ph": {"government_id"},
    "mask_sss_ph": {"financial_id"},
    "mask_cccd": {"government_id"},
    "mask_mst": {"government_id"},
    # India-specific (additional)
    "mask_gstin": {"business_id"},
    "mask_voter_id": {"government_id"},
    "mask_dl_india": {"government_id"},
    "mask_uan": {"financial_id"},
    "mask_ration_card": {"government_id"},
    "mask_vehicle_reg": {"government_id"},
}


def _infer_column_categories_full(entity_name: str) -> set[str]:
    """Comprehensive column category inference matching validate_abac.py."""
    col = entity_name.split(".")[-1].lower()
    categories: set[str] = set()
    if "email" in col:
        categories.add("email")
    if "phone" in col or "mobile" in col:
        categories.add("phone")
    if "ssn" in col or "social_security" in col:
        categories.add("ssn")
    if "name" in col:
        categories.add("name")
    if "address" in col:
        categories.add("address")
    if "birth" in col or col in {"dob", "date_of_birth"}:
        categories.add("date")
    if ("card" in col and "cardholder" not in col and "card_holder" not in col) or "cvv" in col:
        categories.add("card")
    if _identifier_indicates_numeric_amount(col):
        categories.add("amount")
    # Government/financial IDs — country-specific columns
    if any(k in col for k in (
        # ANZ
        "tfn", "medicare", "nhi", "ird", "licence", "passport", "abn", "acn", "crn",
        # India
        "aadhaar", "aadhar", "pan", "gstin", "voter_id", "epic", "driving_licence",
        "uan", "ration_card",
        # SEA (SG/MY)
        "nric", "mykad", "mykas", "mytentera", "fin_number",
        # SEA (TH/ID/PH/VN)
        "thai_id", "nik", "ktp", "npwp", "bpjs", "philsys", "psn",
        "cccd", "cmnd", "can_cuoc",
    )):
        categories.add("government_id")
    if any(k in col for k in ("bsb", "routing", "epf", "kwsp", "cpf", "sss")):
        categories.add("financial_id")
    if any(k in col for k in ("uen", "ssm", "company_reg")):
        categories.add("business_id")
    # PAN can be both a card number and an Indian government ID
    if "pan" in col:
        categories.add("government_id")
    return categories or {"generic"}


def _identifier_indicates_numeric_amount(identifier: str) -> bool:
    """Classify one column/tag-value identifier, never a qualified FQN/blob."""
    tokens = set(re.split(r"[^a-z0-9]+", identifier.lower()))
    qualifiers = {
        "band", "type", "category", "code", "label", "description",
        "tier", "center", "history",
        "bands", "types", "categories", "codes", "labels", "descriptions",
        "tiers", "centers", "histories",
    }
    return bool(
        tokens & {
            "amount", "balance", "limit", "rounded", "price", "cost",
            "salary", "wage", "compensation",
        }
        and not tokens & qualifiers
    )


def _condition_numeric_tag_values(condition: str) -> bool:
    return any(
        _identifier_indicates_numeric_amount(value)
        for value in re.findall(
            r"hasTagValue\(\s*'[^']+'\s*,\s*'([^']+)'\s*\)", condition or ""
        )
    )


def autofix_canonical_function_names(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Normalize function names to canonical forms using the function registry.

    Renames both:
    - function_name references in FGAC policies (HCL)
    - CREATE FUNCTION definitions in masking SQL

    E.g., mask_card_last4 -> mask_credit_card_last4,
          filter_aml_clearance -> filter_aml_compliance

    Returns the total number of renames.
    """
    try:
        from function_registry import FUNCTION_REGISTRY
    except ImportError:
        return 0

    total = 0

    # Normalize HCL (function_name references in FGAC policies)
    text = tfvars_path.read_text()
    new_text, hcl_count = FUNCTION_REGISTRY.normalize_hcl(text)
    if hcl_count:
        tfvars_path.write_text(new_text)
        total += hcl_count
        print(f"  [AUTOFIX] Normalized {hcl_count} function name(s) in ABAC config")

    # Normalize SQL (CREATE FUNCTION definitions)
    if sql_path and sql_path.exists():
        sql_text = sql_path.read_text()
        new_sql, sql_count = FUNCTION_REGISTRY.normalize_sql(sql_text)
        if sql_count:
            sql_path.write_text(new_sql)
            total += sql_count
            print(f"  [AUTOFIX] Normalized {sql_count} function name(s) in masking SQL")

    return total


def autofix_row_filter_column_refs(
    tfvars_path: Path,
    sql_path: Path | None = None,
    ddl_path: Path | None = None,
) -> int:
    """Remove row filter policies whose functions reference columns not in the target table.

    The LLM sometimes generates row filter functions that reference columns
    from a different table (e.g., ``filter_aml_compliance`` references
    ``aml_flag`` from the transactions table but the policy binds it to
    the customers table).  Databricks rejects these at policy-creation time
    with UNRESOLVED_COLUMN.

    We parse the fetched DDL to build a per-table column set, extract
    identifiers from each row filter function body, and remove any FGAC
    policy where the function references a column that doesn't exist in
    the target table.
    """
    if not sql_path or not sql_path.exists():
        return 0
    # Find the DDL file — check explicit path, then common locations
    if not ddl_path or not ddl_path.exists():
        ddl_path = sql_path.parent / "ddl" / "_fetched.sql"  # generated/ddl/_fetched.sql
    if not ddl_path or not ddl_path.exists():
        ddl_path = sql_path.parent.parent / "ddl" / "_fetched.sql"
    if not ddl_path or not ddl_path.exists():
        return 0  # no DDL available — skip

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
    row_filters = [p for p in policies if p.get("policy_type") == "POLICY_TYPE_ROW_FILTER"]
    if not row_filters:
        return 0

    # Parse per-table columns from DDL
    ddl_text = ddl_path.read_text()
    table_columns: dict[str, set[str]] = {}  # full_name -> {col_names}
    for m in re.finditer(
        r"CREATE\s+TABLE\s+([\w.]+)\s*\((.*?)\)\s*;",
        ddl_text, re.IGNORECASE | re.DOTALL,
    ):
        table_name = m.group(1).lower()
        body = m.group(2)
        cols = set()
        for col_m in re.finditer(r"^\s*(\w+)\s+\w+", body, re.MULTILINE):
            cols.add(col_m.group(1).lower())
        if cols:
            table_columns[table_name] = cols

    if not table_columns:
        return 0

    # Parse function bodies from SQL
    sql_text = sql_path.read_text()
    fn_bodies: dict[str, str] = {}  # function_name -> body text
    for m in re.finditer(
        r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\S+\.)*(\w+)\s*\([^)]*\).*?RETURN\s+(.*?)(?:;|\Z)",
        sql_text, re.IGNORECASE | re.DOTALL,
    ):
        fn_bodies[m.group(1).lower()] = m.group(2)

    # SQL keywords to exclude from column-reference detection
    _SQL_KEYWORDS = {
        "select", "from", "where", "and", "or", "not", "in", "is", "null",
        "true", "false", "case", "when", "then", "else", "end", "as", "on",
        "join", "left", "right", "inner", "outer", "group", "by", "order",
        "having", "limit", "between", "like", "exists", "distinct", "union",
        "all", "any", "if", "return", "returns", "string", "int", "integer",
        "boolean", "double", "float", "date", "timestamp", "bigint", "void",
        "current_user",
    }

    # Check each row filter policy
    bad_policy_names: list[str] = []
    for p in row_filters:
        fn_name = (p.get("function_name") or "").lower()
        entity = (p.get("entity_name") or "").lower()
        pname = p.get("name", "")

        if fn_name not in fn_bodies or entity not in table_columns:
            continue

        body = fn_bodies[fn_name]
        table_cols = table_columns[entity]

        # Extract identifiers from the function body
        identifiers = set(re.findall(r"\b([a-z_]\w*)\b", body.lower()))
        identifiers -= _SQL_KEYWORDS
        # Also remove the function's own parameter names
        identifiers -= {fn_name}
        # Remove known SQL function names
        identifiers -= {"concat", "substring", "length", "upper", "lower",
                        "trim", "coalesce", "cast", "abs", "round", "sum",
                        "count", "avg", "min", "max", "date_format",
                        "date_trunc", "datediff", "current_date",
                        "current_timestamp"}

        # Check for identifiers that look like column references but aren't in the table
        # Only flag if the identifier IS a column in some OTHER table (cross-table hallucination)
        all_known_cols = set()
        for cols in table_columns.values():
            all_known_cols |= cols

        bad_refs = identifiers & all_known_cols - table_cols
        # Also check for hallucinated columns: identifiers that look like
        # column names (contain _ and are not SQL builtins) but don't exist
        # in the target table.  Only flag identifiers that are plausible
        # column names (contain underscore, typical of generated schemas).
        hallucinated = {
            ident for ident in identifiers - table_cols - all_known_cols
            if "_" in ident and ident not in {
                "is_account_group_member", "is_member", "current_user",
                "account_group_member",
            }
        }
        all_bad = bad_refs | hallucinated
        if all_bad:
            bad_policy_names.append(pname)
            desc = "cross-table" if bad_refs else "hallucinated"
            print(
                f"  [AUTOFIX] Row filter '{pname}' references {desc} column(s) {sorted(all_bad)} "
                f"not in {entity} — removing policy"
            )

    if not bad_policy_names:
        return 0

    # Remove the bad policies from the HCL text
    bad_set = set(bad_policy_names)
    section = _find_bracket_section(text, "fgac_policies")
    if section is None:
        return 0

    sec_start, sec_end = section
    rewritten = text[sec_start:sec_end]
    blocks = _find_brace_blocks(rewritten)

    for idx in range(len(blocks) - 1, -1, -1):
        blk_start, blk_end = blocks[idx]
        block_text = rewritten[blk_start:blk_end + 1]
        name_m = re.search(r'name\s*=\s*"([^"]+)"', block_text)
        if not name_m or name_m.group(1) not in bad_set:
            continue
        end = blk_end + 1
        while end < len(rewritten) and rewritten[end] in (",", " ", "\t"):
            end += 1
        start = blk_start
        while start > 0 and rewritten[start - 1] in (" ", "\t"):
            start -= 1
        if start > 0 and rewritten[start - 1] == "\n":
            start -= 1
        rewritten = rewritten[:start] + rewritten[end:]

    text = text[:sec_start] + rewritten + text[sec_end:]
    tfvars_path.write_text(text)
    return len(bad_policy_names)


def _remove_policy_block_by_name(text: str, policy_name: str, section: str = "fgac_policies") -> tuple[str, bool]:
    """Remove a policy block from HCL text using brace-counting (handles nested blocks).

    Unlike regex with ``[^}]*``, this correctly handles nested structures like
    ``column_mask = { ... }`` inside policy blocks.

    Returns (new_text, was_removed).
    """
    sec = _find_bracket_section(text, section)
    if not sec:
        return text, False
    sec_start, sec_end = sec
    sec_txt = text[sec_start:sec_end]
    blocks = _find_brace_blocks(sec_txt)
    name_pat = re.compile(r'name\s*=\s*"' + re.escape(policy_name) + r'"')
    for bs, be in reversed(blocks):
        bt = sec_txt[bs:be + 1]
        if name_pat.search(bt):
            abs_s = sec_start + bs
            abs_e = sec_start + be + 1
            # Include trailing comma and whitespace
            while abs_e < len(text) and text[abs_e] in (",", " ", "\t"):
                abs_e += 1
            # Include leading whitespace and newline
            while abs_s > 0 and text[abs_s - 1] in (" ", "\t"):
                abs_s -= 1
            if abs_s > 0 and text[abs_s - 1] == "\n":
                abs_s -= 1
            return text[:abs_s] + text[abs_e:], True
    return text, False


def autofix_duplicate_column_masks(tfvars_path: Path) -> int:
    """Remove FGAC policies that would cause multiple column masks on the same column.

    Databricks does not allow multiple column masks on the same column.  When the
    LLM generates two COLUMN_MASK policies that both match the same tagged columns
    (e.g. one via ``phi_level`` and another via ``clinical_type``), the Terraform
    apply succeeds but queries fail with MULTIPLE_MASKS.

    This autofix:
    1. Builds a map of column → set of tag values from tag_assignments
    2. For each COLUMN_MASK policy, determines which columns it matches
    3. If two policies match the same column, removes the more generic one
       (prefers domain-specific functions over ``mask_redact`` / ``mask_nullify``)

    Returns the number of policies removed.
    """
    try:
        import hcl2
    except ImportError:
        return 0

    text = tfvars_path.read_text()
    try:
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies") or []
    if isinstance(policies, list) and len(policies) == 1 and isinstance(policies[0], list):
        policies = policies[0]
    assignments = cfg.get("tag_assignments") or []
    if isinstance(assignments, list) and len(assignments) == 1 and isinstance(assignments[0], list):
        assignments = assignments[0]

    if not policies or not assignments:
        return 0

    _s = lambda v: (v[0] if isinstance(v, list) else (v or "")).strip()

    # Build column → {tag_key: tag_value} map from tag_assignments
    col_tags: dict[str, dict[str, str]] = {}
    for a in assignments:
        if isinstance(a, list):
            a = a[0] if a else {}
        if _s(a.get("entity_type", "")) != "columns":
            continue
        entity = _s(a.get("entity_name", ""))
        key = _s(a.get("tag_key", ""))
        val = _s(a.get("tag_value", ""))
        if entity and key:
            col_tags.setdefault(entity, {})[key] = val

    # For each COLUMN_MASK policy, find which columns it matches
    generic_fns = {"mask_redact", "mask_nullify", "mask_hash", "mask_pii_partial"}

    policy_columns: list[tuple[int, dict, set[str]]] = []
    for i, p in enumerate(policies):
        if isinstance(p, list):
            p = p[0] if p else {}
        if _s(p.get("policy_type", "")) != "POLICY_TYPE_COLUMN_MASK":
            continue
        condition = _s(p.get("match_condition", ""))
        if not condition:
            continue

        # Extract hasTagValue('key', 'value') pairs from condition
        import re
        tag_matches = re.findall(r"hasTagValue\s*\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)", condition)
        if not tag_matches:
            continue

        # Find columns that match ALL conditions (AND) or ANY condition (OR)
        is_or = " OR " in condition.upper() or " || " in condition
        matched_cols: set[str] = set()
        for col, tags in col_tags.items():
            if is_or:
                if any(tags.get(k) == v for k, v in tag_matches):
                    matched_cols.add(col)
            else:
                if all(tags.get(k) == v for k, v in tag_matches):
                    matched_cols.add(col)

        if matched_cols:
            policy_columns.append((i, p, matched_cols))

    # Find columns covered by multiple policies
    col_to_policies: dict[str, list[int]] = {}
    for idx, (i, p, cols) in enumerate(policy_columns):
        for col in cols:
            col_to_policies.setdefault(col, []).append(idx)

    # Identify policies to remove (prefer specific over generic)
    remove_indices: set[int] = set()
    for col, pidxs in col_to_policies.items():
        if len(pidxs) <= 1:
            continue
        # Sort: generic functions last
        entries = [(pidx, policy_columns[pidx]) for pidx in pidxs]
        specific = [(pidx, e) for pidx, e in entries if _s(e[1].get("function_name", "")) not in generic_fns]
        generic = [(pidx, e) for pidx, e in entries if _s(e[1].get("function_name", "")) in generic_fns]
        if specific and generic:
            # Remove generic ones — specific function is preferred
            for pidx, e in generic:
                remove_indices.add(e[0])  # original policy index
        elif len(specific) > 1:
            # Multiple specific functions overlap on the same column.
            # Keep the one whose function name best matches the column name
            # (e.g. mask_date_to_year for date_of_birth, mask_diagnosis_code
            # for diagnosis_code).  Fall back to keeping the one that covers
            # fewer columns (most targeted).
            col_lower = col.split(".")[-1].lower()
            scored: list[tuple[int, int, int, tuple]] = []
            for pidx, e in specific:
                fn = _s(e[1].get("function_name", "")).lower()
                # Score: how many words in the column name appear in the function name
                col_words = set(col_lower.replace("_", " ").split())
                fn_words = set(fn.replace("mask_", "").replace("_", " ").split())
                name_overlap = len(col_words & fn_words)
                num_cols = len(e[2])  # number of columns matched by this policy
                scored.append((-name_overlap, num_cols, pidx, e))
            scored.sort()
            # Keep the best match (first after sort), remove the rest
            for _, _, pidx, e in scored[1:]:
                remove_indices.add(e[0])

    if not remove_indices:
        return 0

    # Remove the policies from the HCL text by name
    removed = 0
    for idx in sorted(remove_indices, reverse=True):
        p = policies[idx]
        if isinstance(p, list):
            p = p[0] if p else {}
        name = _s(p.get("name", ""))
        if not name:
            continue
        text, was_removed = _remove_policy_block_by_name(text, name)
        if was_removed:
            removed += 1
            print(f"    Removed duplicate mask policy '{name}' (generic function on column already covered by specific policy)")

    if removed:
        text = _cleanup_stray_commas(text)
        tfvars_path.write_text(text)
    return removed


def autofix_forbidden_conditions(tfvars_path: Path) -> int:
    """Remove FGAC policies that use unsupported condition functions.

    Databricks ABAC only supports hasTagValue() and hasTag() in conditions.
    The LLM sometimes generates conditions with columnName(), tableName(),
    or IN() which cause validation failures.

    Returns the number of policies removed.
    """
    import re as _re_fc

    _FORBIDDEN = ["columnName(", "tableName(", " IN (", " IN("]

    text = tfvars_path.read_text()

    try:
        import hcl2
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    policies = cfg.get("fgac_policies") or []
    if isinstance(policies, list) and len(policies) == 1 and isinstance(policies[0], list):
        policies = policies[0]

    _s = lambda v: (v[0] if isinstance(v, list) else (v or "")).strip()

    removed = 0
    for p in policies:
        if isinstance(p, list):
            p = p[0] if p else {}
        condition = _s(p.get("match_condition", "")) or _s(p.get("when_condition", ""))
        if not any(f in condition for f in _FORBIDDEN):
            continue
        name = _s(p.get("name", ""))
        if not name:
            continue
        text, was_removed = _remove_policy_block_by_name(text, name)
        if was_removed:
            removed += 1

    if removed:
        text = _cleanup_stray_commas(text)
        tfvars_path.write_text(text)
    return removed


def autofix_invalid_condition_values(tfvars_path: Path) -> int:
    """Remove FGAC policies whose conditions reference tag values not in tag_policies.

    The LLM sometimes generates hasTagValue('pci_level', 'full_card') in conditions
    when the tag_policy only defines ['public', 'masked_card_last4', 'redacted_cvv'].
    Databricks rejects these at query time with INVALID_TAG_POLICY_VALUE.

    Also removes policies that reference tag_keys not defined in tag_policies
    (complementing autofix_undefined_tag_refs which may miss condition-only refs).

    Returns the number of policies removed.
    """
    try:
        import hcl2
        cfg = hcl2.loads(tfvars_path.read_text())
    except Exception:
        return 0

    # Build allowed map: tag_key → set of allowed values
    allowed: dict[str, set[str]] = {}
    for tp in cfg.get("tag_policies", []):
        k = tp.get("key", "")
        vals = tp.get("values", [])
        if k and vals:
            allowed[k] = set(vals)

    if not allowed:
        return 0

    policies = cfg.get("fgac_policies") or []
    if isinstance(policies, list) and len(policies) == 1 and isinstance(policies[0], list):
        policies = policies[0]

    _s = lambda v: (v[0] if isinstance(v, list) else (v or "")).strip()

    # Find policies with invalid tag refs in conditions
    bad_names: list[str] = []
    for p in policies:
        if isinstance(p, list):
            p = p[0] if p else {}
        name = _s(p.get("name", ""))
        if not name:
            continue
        condition = _s(p.get("match_condition", "")) + " " + _s(p.get("when_condition", ""))
        # Check each hasTagValue('key', 'value') reference
        for m in re.finditer(r"hasTagValue\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", condition):
            ref_key, ref_val = m.group(1), m.group(2)
            if ref_key not in allowed:
                bad_names.append(name)
                print(f"  [AUTOFIX] Removing fgac_policy '{name}': "
                      f"condition references undefined tag_key '{ref_key}'")
                break
            if ref_val not in allowed[ref_key]:
                bad_names.append(name)
                print(f"  [AUTOFIX] Removing fgac_policy '{name}': "
                      f"condition uses tag_value '{ref_val}' not in "
                      f"tag_policy '{ref_key}' {sorted(allowed[ref_key])}")
                break
        # Check hasTag('key') references
        for m in re.finditer(r"hasTag\(\s*'([^']+)'\s*\)", condition):
            ref_key = m.group(1)
            if ref_key not in allowed and name not in bad_names:
                bad_names.append(name)
                print(f"  [AUTOFIX] Removing fgac_policy '{name}': "
                      f"condition references undefined tag_key '{ref_key}' in hasTag()")
                break

    if not bad_names:
        return 0

    text = tfvars_path.read_text()
    for name in bad_names:
        text, _ = _remove_policy_block_by_name(text, name)

    text = _cleanup_stray_commas(text)
    tfvars_path.write_text(text)
    return len(bad_names)


def autofix_malformed_conditions(tfvars_path: Path) -> int:
    """Remove FGAC policies with syntactically invalid conditions.

    Catches compilation errors that would fail at Terraform apply time:
    - Unbalanced parentheses
    - Conditions that are just bare strings (not function calls)
    - Empty conditions for column mask policies (match_condition required)

    Returns the number of policies removed.
    """
    try:
        import hcl2
        cfg = hcl2.loads(tfvars_path.read_text())
    except Exception:
        return 0

    policies = cfg.get("fgac_policies") or []
    if isinstance(policies, list) and len(policies) == 1 and isinstance(policies[0], list):
        policies = policies[0]

    _s = lambda v: (v[0] if isinstance(v, list) else (v or "")).strip()

    bad_names: list[str] = []
    for p in policies:
        if isinstance(p, list):
            p = p[0] if p else {}
        name = _s(p.get("name", ""))
        policy_type = _s(p.get("policy_type", ""))
        if not name:
            continue

        match_cond = _s(p.get("match_condition", ""))
        when_cond = _s(p.get("when_condition", ""))

        # Column masks require a non-empty match_condition
        if policy_type == "POLICY_TYPE_COLUMN_MASK" and not match_cond:
            bad_names.append(name)
            print(f"  [AUTOFIX] Removing fgac_policy '{name}': "
                  f"COLUMN_MASK missing required match_condition")
            continue

        for cond_label, condition in [("match_condition", match_cond), ("when_condition", when_cond)]:
            if not condition:
                continue
            # Unbalanced parentheses
            if condition.count("(") != condition.count(")"):
                bad_names.append(name)
                print(f"  [AUTOFIX] Removing fgac_policy '{name}': "
                      f"unbalanced parentheses in {cond_label}")
                break
            # Condition must contain at least one hasTagValue() or hasTag() call
            if "hasTagValue(" not in condition and "hasTag(" not in condition:
                bad_names.append(name)
                print(f"  [AUTOFIX] Removing fgac_policy '{name}': "
                      f"{cond_label} has no hasTagValue()/hasTag() calls")
                break

    if not bad_names:
        return 0

    text = tfvars_path.read_text()
    for name in bad_names:
        text, _ = _remove_policy_block_by_name(text, name)

    text = _cleanup_stray_commas(text)
    tfvars_path.write_text(text)
    return len(bad_names)
