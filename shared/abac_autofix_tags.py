"""Tag autofixes for a model draft: tag vocabulary canonicalization, invalid,
ambiguous and undefined tag references, uncovered tags, and the column-name
tag maps.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path

from tag_vocabulary import REGISTRY
from hcl_text import (
    _find_brace_blocks,
    _find_bracket_section,
    _render_fgac_policy_block,
    _render_tag_assignment_block,
    _render_tag_policy_block,
    _replace_bracket_section,
)


def _canonical_tag_key(tag_key: str) -> str:
    return REGISTRY.canonical_key(tag_key)


def _tag_key_family(tag_key: str) -> str:
    family = REGISTRY.family_for_key(tag_key)
    if family:
        return family
    canonical = _canonical_tag_key(tag_key)
    return canonical.split("_", 1)[0] if "_" in canonical else canonical


def _canonical_tag_value(tag_key: str, tag_value: str) -> str:
    return REGISTRY.canonical_value(tag_key, tag_value)


def _normalize_has_tag_refs(condition: str) -> tuple[str, int]:
    return REGISTRY.normalize_condition_refs(condition)


def autofix_undefined_tag_refs(tfvars_path: Path) -> int:
    """Remove tag_assignments and fgac_policies that reference undefined tag_keys.

    The LLM may generate tag_assignments or fgac_policies that use tag_key values
    not defined in tag_policies.  These produce validation errors.  This function
    removes such entries so the config can pass validation without requiring manual
    editing.

    Returns the total number of items removed.
    """
    try:
        import hcl2 as _hcl2  # type: ignore
    except ImportError:
        return 0

    text = tfvars_path.read_text()

    try:
        cfg = _hcl2.loads(text)
    except Exception:
        return 0

    # Collect defined tag keys.
    defined_keys: set[str] = set()
    for tp in cfg.get("tag_policies", []):
        k = tp.get("key", "")
        if k:
            defined_keys.add(k)

    if not defined_keys:
        return 0  # nothing to validate against

    total_removed = 0

    # ── Remove tag_assignments with undefined tag_key ──────────────────────
    assignments = cfg.get("tag_assignments", [])
    bad_tag_keys_ta: set[str] = set()
    for ta in assignments:
        k = ta.get("tag_key", "")
        if k and k not in defined_keys:
            bad_tag_keys_ta.add(k)

    if bad_tag_keys_ta:
        # Remove each assignment block that contains `tag_key = "<bad_key>"`.
        # Each assignment is a brace-delimited block inside the tag_assignments list.
        for bad_key in sorted(bad_tag_keys_ta):
            pattern = re.compile(r'tag_key\s*=\s*"' + re.escape(bad_key) + r'"')
            while True:
                m = pattern.search(text)
                if not m:
                    break
                # Find the enclosing { ... } block.
                pos = m.start()
                # Walk backward to find the opening {.
                depth = 0
                block_start = None
                i = pos - 1
                while i >= 0:
                    c = text[i]
                    if c == "}":
                        depth += 1
                    elif c == "{":
                        if depth == 0:
                            block_start = i
                            break
                        depth -= 1
                    i -= 1
                if block_start is None:
                    break
                # Walk forward to find the matching }.
                depth = 0
                block_end = None
                i = block_start
                while i < len(text):
                    c = text[i]
                    if c == "{":
                        depth += 1
                    elif c == "}":
                        depth -= 1
                        if depth == 0:
                            block_end = i
                            break
                    i += 1
                if block_end is None:
                    break
                # Include any trailing comma and whitespace.
                end = block_end + 1
                while end < len(text) and text[end] in (",", " ", "\t"):
                    end += 1
                # Include a leading newline if present.
                start = block_start
                while start > 0 and text[start - 1] in (" ", "\t"):
                    start -= 1
                if start > 0 and text[start - 1] == "\n":
                    start -= 1
                text = text[:start] + text[end:]
                total_removed += 1
                print(f"  [AUTOFIX] Removed tag_assignment with undefined tag_key '{bad_key}'")

    # ── Remove fgac_policies that reference undefined tag_keys ────────────
    policies = cfg.get("fgac_policies", [])
    bad_policy_names: list[str] = []
    for p in policies:
        # Collect all condition expressions from this policy.
        # Policies may use either a top-level match_condition/when_condition
        # or a nested conditions list with condition fields.
        cond_exprs: list[str] = []
        for key in ("match_condition", "when_condition"):
            val = p.get(key, "")
            if isinstance(val, list):
                val = val[0] if val else ""
            if val:
                cond_exprs.append(val)
        for cond_block in p.get("conditions", []):
            cond_expr = cond_block.get("condition", "") if isinstance(cond_block, dict) else ""
            if cond_expr:
                cond_exprs.append(cond_expr)

        for cond_expr in cond_exprs:
            for m in re.finditer(r"hasTagValue\(\s*'([^']+)'", cond_expr):
                if m.group(1) not in defined_keys:
                    pname = p.get("name", "")
                    if pname and pname not in bad_policy_names:
                        bad_policy_names.append(pname)
                        print(
                            f"  [AUTOFIX] Removing fgac_policy '{pname}': "
                            f"references undefined tag_key '{m.group(1)}'"
                        )

    if bad_policy_names:
        # Reuse the _remove_block logic from autofix_fgac_policy_count inline.
        def _remove_block(txt: str, block_name: str) -> tuple[str, bool]:
            name_pat = re.compile(r'name\s*=\s*"' + re.escape(block_name) + r'"')
            bm = name_pat.search(txt)
            if not bm:
                return txt, False
            pos = bm.start()
            depth = 0
            block_start = None
            i = pos - 1
            while i >= 0:
                c = txt[i]
                if c == "}":
                    depth += 1
                elif c == "{":
                    if depth == 0:
                        block_start = i
                        break
                    depth -= 1
                i -= 1
            if block_start is None:
                return txt, False
            depth = 0
            block_end = None
            i = block_start
            while i < len(txt):
                c = txt[i]
                if c == "{":
                    depth += 1
                elif c == "}":
                    depth -= 1
                    if depth == 0:
                        block_end = i
                        break
                i += 1
            if block_end is None:
                return txt, False
            end = block_end + 1
            while end < len(txt) and txt[end] in (",", " ", "\t"):
                end += 1
            start = block_start
            while start > 0 and txt[start - 1] in (" ", "\t"):
                start -= 1
            if start > 0 and txt[start - 1] == "\n":
                start -= 1
            return txt[:start] + txt[end:], True

        for pname in bad_policy_names:
            text, removed = _remove_block(text, pname)
            if removed:
                total_removed += 1

    if total_removed:
        tfvars_path.write_text(text)

    return total_removed


def autofix_invalid_tag_values(tfvars_path: Path) -> int:
    """Remove tag_assignments whose tag_value is not in the allowed values for its tag_key.

    The LLM may generate tag_assignments with tag_values that don't match
    the values defined in tag_policies (e.g. ``rounded`` instead of
    ``rounded_amounts``).  This function removes such entries.

    Uses block-level matching (``_find_bracket_section`` + ``_find_brace_blocks``)
    to avoid cross-block regex issues where a DOTALL pattern could span
    multiple ``{ … }`` blocks and accidentally remove valid assignments.

    Returns the total number of items removed.
    """
    try:
        import hcl2 as _hcl2  # type: ignore
    except ImportError:
        return 0

    text = tfvars_path.read_text()

    try:
        cfg = _hcl2.loads(text)
    except Exception:
        return 0

    # Build map: tag_key → set of allowed values.
    allowed: dict[str, set[str]] = {}
    for tp in cfg.get("tag_policies", []):
        k = tp.get("key", "")
        vals = tp.get("values", [])
        if k and vals:
            allowed[k] = set(vals)

    if not allowed:
        return 0

    # Find tag_assignments with invalid values via hcl2 (order-independent).
    bad_pairs: set[tuple[str, str]] = set()  # (tag_key, tag_value)
    for ta in cfg.get("tag_assignments", []):
        k = ta.get("tag_key", "")
        v = ta.get("tag_value", "")
        registry_allowed = REGISTRY.is_allowed_value(k, v)
        if registry_allowed is False:
            bad_pairs.add((k, v))
            continue
        if k in allowed and v and v not in allowed[k]:
            bad_pairs.add((k, v))

    if not bad_pairs:
        return 0

    # Use block-level matching to remove only the exact blocks that contain
    # the invalid (tag_key, tag_value) pair — no cross-block regex.
    section = _find_bracket_section(text, "tag_assignments")
    if section is None:
        return 0

    sec_start, sec_end = section
    section_text = text[sec_start:sec_end]
    blocks = _find_brace_blocks(section_text)
    if not blocks:
        return 0

    # Identify blocks to remove by checking each block individually.
    remove_indices: list[int] = []
    for idx, (blk_start, blk_end) in enumerate(blocks):
        block_text = section_text[blk_start:blk_end + 1]
        tag_key_m = re.search(r'tag_key\s*=\s*"([^"]+)"', block_text)
        tag_val_m = re.search(r'tag_value\s*=\s*"([^"]+)"', block_text)
        if not tag_key_m or not tag_val_m:
            continue
        pair = (tag_key_m.group(1), tag_val_m.group(1))
        if pair in bad_pairs:
            remove_indices.append(idx)

    if not remove_indices:
        return 0

    # Remove blocks in reverse order to preserve earlier offsets.
    rewritten = section_text
    for idx in reversed(remove_indices):
        blk_start, blk_end = blocks[idx]
        # Include trailing comma/whitespace.
        end = blk_end + 1
        while end < len(rewritten) and rewritten[end] in (",", " ", "\t"):
            end += 1
        # Include leading whitespace/newline.
        start = blk_start
        while start > 0 and rewritten[start - 1] in (" ", "\t"):
            start -= 1
        if start > 0 and rewritten[start - 1] == "\n":
            start -= 1
        bad_key = re.search(r'tag_key\s*=\s*"([^"]+)"', rewritten[blk_start:blk_end + 1]).group(1)
        bad_val = re.search(r'tag_value\s*=\s*"([^"]+)"', rewritten[blk_start:blk_end + 1]).group(1)
        rewritten = rewritten[:start] + rewritten[end:]
        print(
            f"  [AUTOFIX] Removed tag_assignment with invalid value "
            f"'{bad_val}' for tag_key '{bad_key}'"
        )

    text = text[:sec_start] + rewritten + text[sec_end:]
    tfvars_path.write_text(text)

    return len(remove_indices)


def _infer_column_categories(entity_name: str) -> set[str]:
    col = entity_name.split(".")[-1].lower()
    categories: set[str] = set()
    if "email" in col:
        categories.add("email")
    if "phone" in col or "mobile" in col:
        categories.add("phone")
    return categories


def autofix_ambiguous_tag_values(tfvars_path: Path) -> int:
    """Normalize ambiguous mixed-type tag values to type-safe concrete values."""
    text = tfvars_path.read_text()
    section = _find_bracket_section(text, "tag_assignments")
    if section is None:
        return 0

    sec_start, sec_end = section
    section_text = text[sec_start:sec_end]
    blocks = _find_brace_blocks(section_text)
    if not blocks:
        return 0

    rewritten = section_text
    updates = 0
    normalized_values: set[tuple[str, str]] = set()  # (tag_key, normalized_value)
    for blk_start, blk_end in reversed(blocks):
        block_text = rewritten[blk_start:blk_end + 1]
        entity_type_match = re.search(r'entity_type\s*=\s*"([^"]+)"', block_text)
        entity_name_match = re.search(r'entity_name\s*=\s*"([^"]+)"', block_text)
        tag_key_match = re.search(r'tag_key\s*=\s*"([^"]+)"', block_text)
        tag_value_match = re.search(r'tag_value\s*=\s*"([^"]+)"', block_text)
        if not (entity_type_match and entity_name_match and tag_key_match and tag_value_match):
            continue

        entity_type = entity_type_match.group(1)
        entity_name = entity_name_match.group(1)
        tag_key = tag_key_match.group(1)
        tag_value = tag_value_match.group(1)
        if entity_type != "columns" or tag_value != "masked_contact":
            continue

        categories = _infer_column_categories(entity_name)
        if categories == {"email"}:
            normalized_value = "masked_email"
        elif categories == {"phone"}:
            normalized_value = "masked_phone"
        else:
            continue

        updated_block = re.sub(
            r'(tag_value\s*=\s*")masked_contact(")',
            rf"\1{normalized_value}\2",
            block_text,
            count=1,
        )
        if updated_block == block_text:
            continue

        rewritten = rewritten[:blk_start] + updated_block + rewritten[blk_end + 1:]
        normalized_values.add((tag_key, normalized_value))
        updates += 1
        print(
            f"  [AUTOFIX] Normalized {tag_key} on '{entity_name}' "
            f"from 'masked_contact' to '{normalized_value}'"
        )

    if not updates:
        return 0

    text = text[:sec_start] + rewritten + text[sec_end:]

    # Also add normalized values to tag_policies so that
    # autofix_invalid_tag_values (which runs next) doesn't remove
    # the assignments we just normalized.
    for tag_key, norm_val in normalized_values:
        tp_pattern = re.compile(
            r'(\{\s*key\s*=\s*"' + re.escape(tag_key) + r'"[^}]*?values\s*=\s*\[)([^\]]*?)(\])',
            re.DOTALL,
        )
        tp_match = tp_pattern.search(text)
        if tp_match:
            existing_vals = re.findall(r'"([^"]+)"', tp_match.group(2))
            if norm_val not in existing_vals:
                new_vals = tp_match.group(2).rstrip()
                if new_vals and not new_vals.rstrip().endswith(","):
                    new_vals += ","
                new_vals += f' "{norm_val}"'
                text = text[:tp_match.start(2)] + new_vals + text[tp_match.end(2):]
                print(f"  [AUTOFIX] Added '{norm_val}' to tag_policy '{tag_key}'")

    tfvars_path.write_text(text)
    return updates


def autofix_canonical_tag_vocabulary(tfvars_path: Path) -> int:
    """Normalize tag keys/values and collapse duplicate tag_policies entries."""
    text = tfvars_path.read_text()
    try:
        import hcl2
        cfg = hcl2.loads(text)
    except Exception:
        return 0

    updates = 0

    policies = cfg.get("tag_policies", []) or []
    merged_policies: list[dict] = []
    merged_by_key: dict[str, dict] = {}
    for policy in policies:
        if isinstance(policy, list):
            policy = policy[0] if policy else {}
        key = policy.get("key", "")
        if not key:
            continue
        canonical_key = _canonical_tag_key(key)
        if canonical_key != key:
            updates += 1
            print(f"  [AUTOFIX] Normalized tag_policy key '{key}' to '{canonical_key}'")
        normalized_values: list[str] = []
        for value in policy.get("values", []) or []:
            canonical_value = _canonical_tag_value(canonical_key, value)
            if canonical_value != value:
                updates += 1
                print(
                    f"  [AUTOFIX] Normalized tag_policy value '{value}' "
                    f"to '{canonical_value}' for key '{canonical_key}'"
                )
            if REGISTRY.is_allowed_value(canonical_key, canonical_value) is False:
                updates += 1
                print(
                    f"  [AUTOFIX] Removed tag_policy value '{canonical_value}' "
                    f"for key '{canonical_key}' because it is not in the registry"
                )
                continue
            if canonical_value not in normalized_values:
                normalized_values.append(canonical_value)

        entry = merged_by_key.get(canonical_key)
        if entry is None:
            entry = {
                "key": canonical_key,
                "description": policy.get("description", ""),
                "values": [],
            }
            merged_by_key[canonical_key] = entry
            merged_policies.append(entry)
        elif key != canonical_key:
            updates += 1
        if not entry.get("description") and policy.get("description"):
            entry["description"] = policy.get("description", "")
        for value in normalized_values:
            if value not in entry["values"]:
                entry["values"].append(value)

    assignments = cfg.get("tag_assignments", []) or []
    normalized_assignments: list[dict] = []
    seen_assignments: set[tuple[str, str, str, str]] = set()
    for assignment in assignments:
        if isinstance(assignment, list):
            assignment = assignment[0] if assignment else {}
        normalized = dict(assignment)
        key = normalized.get("tag_key", "")
        value = normalized.get("tag_value", "")
        canonical_key = _canonical_tag_key(key)
        canonical_value = _canonical_tag_value(canonical_key, value)
        if canonical_key != key:
            updates += 1
            print(f"  [AUTOFIX] Normalized tag_assignment key '{key}' to '{canonical_key}'")
        if canonical_value != value:
            updates += 1
            print(
                f"  [AUTOFIX] Normalized tag_assignment value '{value}' "
                f"to '{canonical_value}' for key '{canonical_key}'"
            )
        normalized["tag_key"] = canonical_key
        normalized["tag_value"] = canonical_value
        signature = (
            normalized.get("entity_type", ""),
            normalized.get("entity_name", ""),
            canonical_key,
            canonical_value,
        )
        if signature in seen_assignments:
            updates += 1
            print(
                "  [AUTOFIX] Removed duplicate tag_assignment "
                f"'{signature[1]} {canonical_key}={canonical_value}'"
            )
            continue
        seen_assignments.add(signature)
        normalized_assignments.append(normalized)

    policies_cfg = cfg.get("fgac_policies", []) or []
    normalized_fgac_policies: list[dict] = []
    for policy in policies_cfg:
        if isinstance(policy, list):
            policy = policy[0] if policy else {}
        normalized = dict(policy)
        for field in ("match_condition", "when_condition"):
            condition = normalized.get(field, "")
            if not condition:
                continue
            normalized_condition, n_updates = _normalize_has_tag_refs(str(condition))
            if n_updates:
                updates += n_updates
                print(
                    f"  [AUTOFIX] Normalized {n_updates} tag ref(s) in "
                    f"fgac_policy '{normalized.get('name', '?')}' field '{field}'"
                )
                normalized[field] = normalized_condition
        normalized_fgac_policies.append(normalized)

    if not updates:
        return 0

    text = _replace_bracket_section(
        text,
        "tag_policies",
        [_render_tag_policy_block(policy) for policy in merged_policies],
    )
    text = _replace_bracket_section(
        text,
        "tag_assignments",
        [_render_tag_assignment_block(assignment) for assignment in normalized_assignments],
    )
    text = _replace_bracket_section(
        text,
        "fgac_policies",
        [_render_fgac_policy_block(policy) for policy in normalized_fgac_policies],
    )
    tfvars_path.write_text(text)
    return updates


# ---------------------------------------------------------------------------
# PII column patterns → tag assignments.  Used by autofix_untagged_pii_columns
# to detect columns that the LLM forgot to tag.
# ---------------------------------------------------------------------------
_PII_COLUMN_TAG_MAP: list[tuple[list[str], str, str]] = [
    # (column name substrings, tag_key, tag_value)
    (["email", "email_address", "contact_email"],            "pii_level", "masked_email"),
    (["phone", "mobile", "telephone", "contact_number"],     "pii_level", "masked_phone"),
    (["address", "street_address", "residential_address"],   "pii_level", "redacted_address"),
    (["date_of_birth", "dob", "birth_date", "birthdate"],    "pii_level", "masked_dob"),
    (["ssn", "social_security"],                             "pii_level", "masked_ssn"),
    # Person names (backstop only — realistic data is tagged natively as class.name).
    # Bare "name" is matched exactly via _PII_EXACT_COLUMN_TAG_MAP, not as a
    # substring, so username/table_name/file_name are not swept in.
    (["full_name", "first_name", "last_name", "given_name", "surname",
      "family_name", "middle_name"],                         "pii_level", "masked_name"),
    # ANZ
    (["tfn", "tax_file_number"],                             "pii_level", "masked_tfn"),
    (["medicare", "medicare_number"],                        "pii_level", "masked_medicare"),
    (["bsb", "bsb_number"],                                 "pii_level", "masked_bsb"),
    # India
    (["aadhaar", "aadhar"],                                  "pii_level", "masked_aadhaar"),
    # SEA
    (["nric"],                                               "pii_level", "masked_nric"),
    (["mykad"],                                              "pii_level", "masked_mykad"),
    # Financial
    (["account_number", "bank_account"],                     "pii_level", "masked_account"),
    (["card_number", "credit_card", "pan"],                  "pci_level", "masked_card_last4"),
    (["cvv", "cvc", "card_verification"],                    "pci_level", "redacted_cvv"),
]


# Exact-column-name patterns (no substring matching) for hints too generic to
# match as substrings.
_PII_EXACT_COLUMN_TAG_MAP: list[tuple[list[str], str, str]] = [
    (["name"],                                               "pii_level", "masked_name"),
]


# Columns that look like amounts/balances → financial_sensitivity tag
_FINANCIAL_COLUMN_TAG_MAP: list[tuple[list[str], str, str]] = [
    (["balance", "amount", "credit_limit", "debit_amount",
      "transaction_amount", "transfer_amount"],              "financial_sensitivity", "rounded_amounts"),
]


# Maps each tag_value added by PII autofix to the list of masking functions
# that could cover it. A tag is only added if at least one covering function
# is available in the SQL file — otherwise the tag would be uncovered and
# fail validation.
_PII_TAG_REQUIRED_FUNCTIONS: dict[str, list[str]] = {
    "masked_email":     ["mask_email", "mask_pii_partial", "mask_redact"],
    "masked_phone":     ["mask_phone", "mask_pii_partial", "mask_redact"],
    "redacted_address": ["mask_redact", "mask_pii_partial"],
    "masked_dob":       ["mask_date_to_year"],
    "masked_ssn":       ["mask_ssn", "mask_redact", "mask_pii_partial"],
    "masked_name":      ["mask_full_name", "mask_name", "mask_redact", "mask_pii_partial"],
    "masked_tfn":       ["mask_tfn", "mask_redact"],
    "masked_medicare":  ["mask_medicare", "mask_redact"],
    "masked_bsb":       ["mask_bsb", "mask_redact"],
    "masked_aadhaar":   ["mask_aadhaar", "mask_pan_india", "mask_redact"],
    "masked_nric":      ["mask_nric", "mask_redact"],
    "masked_mykad":     ["mask_mykad", "mask_redact"],
    "masked_account":   ["mask_redact", "mask_pii_partial"],
    "masked_card_last4": ["mask_credit_card_last4", "mask_credit_card_full", "mask_redact"],
    "redacted_cvv":     ["mask_redact", "mask_nullify"],
}


def autofix_remove_uncovered_tags(tfvars_path: Path, sql_path: Path | None = None) -> int:
    """Deprecated safety shim: uncovered sensitive tags are never removed.

    Coverage gaps are intentionally preserved for the blocking coverage gate.
    """
    return 0

    """Last-resort: remove tag_assignments that no active FGAC policy covers.

    After all other autofixes have had a chance, any non-public tag_assignment
    that is not matched by any COLUMN_MASK or ROW_FILTER policy will fail
    validation with "is not covered by any active fgac_policy".  Removing the
    tag is safer than blocking the apply — the governance surface is reduced
    but deploy succeeds.

    A policy is considered "inactive" (doesn't cover tags) if:
    - It has no match_condition/when_condition for the entity type
    - Its function_name is not defined in the SQL file (deploy would fail)

    This catches cases the targeted cleanups miss:
    - PII tags whose covering functions weren't generated by the LLM
    - LLM-generated row-filter tags without matching filter_* functions
    - Financial tags that escaped the financial_sensitivity cleanup
    - Tags covered by policies whose function is missing from SQL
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

    assignments = cfg.get("tag_assignments", []) or []
    if isinstance(assignments, list) and len(assignments) == 1 and isinstance(assignments[0], list):
        assignments = assignments[0]
    policies = cfg.get("fgac_policies", []) or []
    if isinstance(policies, list) and len(policies) == 1 and isinstance(policies[0], list):
        policies = policies[0]

    if not assignments:
        return 0

    # Parse available SQL functions — policies referencing missing functions
    # are "inactive" (the validator treats them the same way).
    available_fns: set[str] = set()
    if sql_path and sql_path.exists():
        available_fns = set(re.findall(
            r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\S+\.)*(\w+)\s*\(",
            sql_path.read_text(), re.IGNORECASE,
        ))

    _s = lambda v: (v[0] if isinstance(v, list) else (v or "")).strip()

    def _requires_coverage(tag_value: str) -> bool:
        return tag_value.strip().lower() not in {"public", "general", "exact"}

    # Normalize assignments to dicts
    flat_assignments = []
    for ta in assignments:
        if isinstance(ta, list):
            ta = ta[0] if ta else {}
        flat_assignments.append(ta)

    flat_policies = []
    for p in policies:
        if isinstance(p, list):
            p = p[0] if p else {}
        flat_policies.append(p)

    # Build column/table tag maps (for condition evaluation)
    col_tags: dict[str, dict[str, set[str]]] = {}
    table_tags: dict[str, dict[str, set[str]]] = {}
    for ta in flat_assignments:
        etype = _s(ta.get("entity_type", ""))
        ename = _s(ta.get("entity_name", ""))
        tkey = _s(ta.get("tag_key", ""))
        tval = _s(ta.get("tag_value", ""))
        if not ename or not tkey:
            continue
        if etype == "columns":
            col_tags.setdefault(ename, {}).setdefault(tkey, set()).add(tval)
        elif etype == "tables":
            table_tags.setdefault(ename, {}).setdefault(tkey, set()).add(tval)

    def _condition_matches(condition: str, tags: dict[str, set[str]]) -> bool:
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

    def _table_of(etype: str, ename: str) -> str:
        if etype == "tables":
            return ename
        if etype == "columns":
            return ".".join(ename.split(".")[:3])
        return ""

    def _policy_covers(policy: dict, ta: dict) -> bool:
        etype = _s(ta.get("entity_type", ""))
        ename = _s(ta.get("entity_name", ""))
        ptype = _s(policy.get("policy_type", ""))
        p_cat = _s(policy.get("catalog", "")) or _s(policy.get("function_catalog", ""))
        table_fqn = _table_of(etype, ename)
        if not table_fqn:
            return False
        entity_catalog = table_fqn.split(".")[0] if "." in table_fqn else table_fqn
        if p_cat and entity_catalog != p_cat:
            return False

        # Policy is inactive if its function isn't in the SQL file —
        # the validator skips these, so we should too.
        if available_fns:
            pfn = _s(policy.get("function_name", "")).split(".")[-1]
            if pfn and pfn not in available_fns:
                return False

        match_cond = _s(policy.get("match_condition", ""))
        when_cond = _s(policy.get("when_condition", ""))

        if etype == "columns":
            if ptype != "POLICY_TYPE_COLUMN_MASK":
                return False
            ctags = col_tags.get(ename, {})
            ttags = table_tags.get(table_fqn, {})
            if not _condition_matches(match_cond, ctags):
                return False
            return _condition_matches(when_cond, ttags)

        if etype == "tables":
            if ptype != "POLICY_TYPE_ROW_FILTER":
                return False
            if not when_cond:
                return False
            return _condition_matches(when_cond, table_tags.get(ename, {}))

        return False

    # Identify uncovered non-public tag_assignments
    uncovered: list[dict] = []
    for ta in flat_assignments:
        tval = _s(ta.get("tag_value", ""))
        if not _requires_coverage(tval):
            continue
        if not any(_policy_covers(p, ta) for p in flat_policies):
            uncovered.append(ta)

    if not uncovered:
        return 0

    # Remove uncovered blocks via brace-counting (handles nested blocks safely)
    section = _find_bracket_section(text, "tag_assignments")
    if not section:
        return 0

    sec_start, sec_end = section
    sec_txt = text[sec_start:sec_end]
    blocks = _find_brace_blocks(sec_txt)

    def _block_matches_ta(block_text: str, ta: dict) -> bool:
        ename = _s(ta.get("entity_name", ""))
        tkey = _s(ta.get("tag_key", ""))
        tval = _s(ta.get("tag_value", ""))
        return bool(
            re.search(r'entity_name\s*=\s*"' + re.escape(ename) + r'"', block_text)
            and re.search(r'tag_key\s*=\s*"' + re.escape(tkey) + r'"', block_text)
            and re.search(r'tag_value\s*=\s*"' + re.escape(tval) + r'"', block_text)
        )

    # Process blocks in reverse so earlier offsets stay valid
    remaining_uncovered = list(uncovered)
    removed = 0
    for bs, be in reversed(blocks):
        if not remaining_uncovered:
            break
        bt = sec_txt[bs:be + 1]
        matched_ta = None
        for ta in remaining_uncovered:
            if _block_matches_ta(bt, ta):
                matched_ta = ta
                break
        if not matched_ta:
            continue
        abs_s = sec_start + bs
        abs_e = sec_start + be + 1
        while abs_e < len(text) and text[abs_e] in (",", " ", "\t"):
            abs_e += 1
        while abs_s > 0 and text[abs_s - 1] in (" ", "\t"):
            abs_s -= 1
        if abs_s > 0 and text[abs_s - 1] == "\n":
            abs_s -= 1
        text = text[:abs_s] + text[abs_e:]
        removed += 1
        ename = _s(matched_ta.get("entity_name", ""))
        tkey = _s(matched_ta.get("tag_key", ""))
        tval = _s(matched_ta.get("tag_value", ""))
        print(f"  [AUTOFIX] Removed uncovered tag_assignment: {ename} ({tkey}={tval})")
        remaining_uncovered.remove(matched_ta)

    if removed:
        tfvars_path.write_text(text)
    return removed
