"""Country and industry overlays: loading shared/countries/ and shared/industries/
and the industry detection guidance for the prompt.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import sys

from abac_constants import SCRIPT_DIR


COUNTRIES_DIR = SCRIPT_DIR / "countries"
INDUSTRIES_DIR = SCRIPT_DIR / "industries"


def load_country_overlays(country_codes: list[str]) -> str:
    """Load country/region YAML overlays and return combined prompt text.

    Each code maps to a YAML file in shared/countries/ (e.g. "ANZ" -> ANZ.yaml).
    Returns the concatenated prompt_overlay text plus formatted masking function
    signatures, ready for injection into the LLM prompt.
    """
    import yaml

    parts: list[str] = []
    total_identifiers = 0

    for code in country_codes:
        code_upper = code.strip().upper()
        yaml_path = COUNTRIES_DIR / f"{code_upper}.yaml"
        if not yaml_path.exists():
            available = sorted(
                p.stem for p in COUNTRIES_DIR.glob("*.yaml") if not p.stem.startswith("_")
            )
            print(f"  ERROR: Country overlay file not found: {yaml_path}")
            print(f"  Available: {', '.join(available) or '(none)'}")
            sys.exit(1)

        with open(yaml_path) as f:
            data = yaml.safe_load(f)

        overlay_name = data.get("name", code_upper)
        identifiers = data.get("identifiers", [])
        prompt_overlay = data.get("prompt_overlay", "")
        total_identifiers += len(identifiers)

        if prompt_overlay:
            parts.append(prompt_overlay.rstrip())

        print(f"  Country overlay: {code_upper} ({overlay_name}) — "
              f"{len(identifiers)} identifier(s), "
              f"{len(data.get('masking_functions', []))} masking function(s)")

    if not parts:
        return ""

    return "\n\n".join(parts) + "\n"


def load_industry_overlays(industry_codes: list[str]) -> str:
    """Load industry YAML overlays and return combined prompt text.

    Each code maps to a YAML file in shared/industries/ (e.g. "healthcare" -> healthcare.yaml).
    Returns the concatenated prompt_overlay text plus group templates and access patterns,
    ready for injection into the LLM prompt.
    """
    import yaml

    parts: list[str] = []

    for code in industry_codes:
        code_lower = code.strip().lower()
        yaml_path = INDUSTRIES_DIR / f"{code_lower}.yaml"
        if not yaml_path.exists():
            available = sorted(
                p.stem for p in INDUSTRIES_DIR.glob("*.yaml") if not p.stem.startswith("_")
            )
            print(f"  ERROR: Industry overlay file not found: {yaml_path}")
            print(f"  Available: {', '.join(available) or '(none)'}")
            sys.exit(1)

        with open(yaml_path) as f:
            data = yaml.safe_load(f)

        overlay_name = data.get("name", code_lower)
        identifiers = data.get("identifiers", [])
        prompt_overlay = data.get("prompt_overlay", "")
        group_templates = data.get("group_templates", {})
        access_patterns = data.get("access_patterns", [])

        if prompt_overlay:
            parts.append(prompt_overlay.rstrip())

        if group_templates:
            lines = [f"\n**Suggested Group Templates ({overlay_name}):**"]
            for gname, gdef in group_templates.items():
                lines.append(f"- `{gname}`: {gdef.get('description', '')} (access: {gdef.get('access_level', '')})")
            parts.append("\n".join(lines))

        if access_patterns:
            lines = [f"\n**Access Patterns ({overlay_name}):**"]
            for ap in access_patterns:
                lines.append(f"- **{ap['name']}**: {ap.get('description', '')}. {ap.get('guidance', '')}")
            parts.append("\n".join(lines))

        print(f"  Industry overlay: {code_lower} ({overlay_name}) — "
              f"{len(identifiers)} identifier(s), "
              f"{len(data.get('masking_functions', []))} masking function(s), "
              f"{len(group_templates)} group template(s)")

    if not parts:
        return ""

    return "\n\n".join(parts) + "\n"


def build_industry_detection_guidance(ddl_text: str, industry_codes: list[str]) -> tuple[str, str]:
    """Detect overlay-specific columns in DDL and return prompt + comment guidance.

    This keeps multi-industry generations from collapsing to the dominant domain
    when the DDL clearly contains identifiers from several overlays.
    """
    try:
        import yaml
    except ImportError:
        return "", ""

    ddl_lower = ddl_text.lower()
    matched_lines: list[str] = []
    seen_functions: set[str] = set()
    seen_comments: set[str] = set()

    for code in industry_codes:
        yaml_path = INDUSTRIES_DIR / f"{code.strip().lower()}.yaml"
        if not yaml_path.exists():
            continue
        with open(yaml_path) as f:
            data = yaml.safe_load(f) or {}
        overlay_name = data.get("name", code)
        for ident in data.get("identifiers", []):
            hints = [h.lower() for h in ident.get("column_hints", [])]
            matched = [hint for hint in hints if hint and hint in ddl_lower]
            if not matched:
                continue
            fn = ident.get("masking_function") or ""
            comment_key = (
                overlay_name,
                ident.get("name", ""),
                fn,
                tuple(sorted(set(matched))),
            )
            if comment_key in seen_comments:
                continue
            seen_comments.add(comment_key)
            fn_text = f" use `{fn}`" if fn and fn != "null" else ""
            matched_lines.append(
                f"- `{overlay_name}` detected `{ident.get('name', '')}` via {sorted(set(matched))};{fn_text}"
            )
            if fn and fn != "null":
                seen_functions.add(fn)

    if not matched_lines:
        return "", ""

    prompt = (
        "\n### OVERLAY MATCHES DETECTED IN THE DDL\n\n"
        "The following overlay-specific identifiers are present in the schema. "
        "Your generated ABAC output must preserve coverage for each matched domain"
        " and include the corresponding masking concepts and functions when applicable.\n"
        + "\n".join(matched_lines)
        + "\n"
    )
    comments = (
        "# Overlay-specific identifiers detected in the DDL.\n"
        "# Preserve coverage for these domains in the generated config:\n"
        + "\n".join(f"# {line[2:]}" if line.startswith("- ") else f"# {line}" for line in matched_lines)
        + "\n"
    )
    return prompt, comments
