"""Genie config autofixes: required genie_space_configs fields, missing space
entries and the derived ACL sidecar.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import json
import re
from pathlib import Path

from treatment_derivation import ACL_NEUTRAL_FALLBACK_COMMENT
from hcl_text import (
    _find_brace_blocks,
    _find_bracket_section,
    format_genie_space_configs_hcl,
    remove_hcl_top_level_block,
)
from abac_tfvars import _validated_discovered_table_agents


def autofix_genie_config_fields(tfvars_path: Path) -> int:
    """Ensure sql_filters/sql_expressions/sql_measures/join_specs objects have
    all required fields (comment, instruction, display_name, etc.).

    The LLM sometimes omits optional-looking fields that Terraform actually requires.
    Uses bracket-depth counting (not regex) to correctly handle ``]`` or ``}``
    inside quoted SQL strings.
    Returns the number of fields added.
    """
    text = tfvars_path.read_text()
    added = 0

    # Required fields for each section type and the defaults to inject
    section_required: dict[str, list[str]] = {
        "sql_filters": ["sql", "display_name", "comment", "instruction"],
        "sql_expressions": ["alias", "sql", "display_name", "comment", "instruction"],
        "sql_measures": ["alias", "sql", "display_name", "comment", "instruction"],
        "join_specs": [
            "left_table", "right_table", "sql",
            "comment", "instruction", "left_alias", "right_alias",
        ],
    }

    for section, required_fields in section_required.items():
        # Find ALL occurrences of this section in the file (there may be one
        # per Genie agent in an assembled multi-space file).  Process in
        # reverse order so that earlier offsets are not shifted by edits.
        all_ranges: list[tuple[int, int]] = []
        search_start = 0
        while True:
            rng = _find_bracket_section(text[search_start:], section)
            if rng is None:
                break
            all_ranges.append((search_start + rng[0], search_start + rng[1]))
            search_start += rng[1] + 1  # skip past the closing ]

        for sec_start, sec_end in reversed(all_ranges):
            section_text = text[sec_start:sec_end]

            # Find each { ... } block inside the section content
            blocks = _find_brace_blocks(section_text)
            if not blocks:
                continue

            # Process blocks in reverse order so edits don't shift earlier offsets
            new_section = section_text
            for blk_start, blk_end in reversed(blocks):
                # block_content is the text BETWEEN { and }
                block_content = new_section[blk_start + 1 : blk_end]
                existing_keys = set(
                    m.group(1)
                    for m in re.finditer(r"^\s*(\w+)\s*=", block_content, re.MULTILINE)
                )
                missing = [f for f in required_fields if f not in existing_keys]
                if not missing:
                    continue
                # Find the indentation from an existing field
                indent_match = re.search(r"^(\s+)\w+\s*=", block_content, re.MULTILINE)
                indent = indent_match.group(1) if indent_match else "        "
                extra_lines = "\n".join(f'{indent}{f} = ""' for f in missing)
                # Preserve indentation: strip trailing whitespace from existing
                # content, append missing fields, then re-add proper indent before }
                stripped = block_content.rstrip()
                # Detect indent of the closing brace (one level less than field indent)
                brace_indent = indent[:-2] if len(indent) >= 2 else "      "
                new_block_content = stripped + "\n" + extra_lines + "\n" + brace_indent
                new_section = (
                    new_section[: blk_start + 1]
                    + new_block_content
                    + new_section[blk_end:]
                )
                added += len(missing)

            if new_section != section_text:
                text = text[:sec_start] + new_section + text[sec_end:]

    if added:
        tfvars_path.write_text(text)
    return added


def autofix_acl_groups(
    tfvars_path: Path,
    env_tfvars_path: Path | None = None,
    *,
    reject_draft_acls: bool = False,
    defer_unmapped: bool = False,
) -> int:
    """Resolve ACLs from user-owned env input or fresh policy derivation.

    ACL fields emitted by the model in the generated draft are deliberately
    ignored. Durable explicit intent belongs only in env.auto.tfvars.

    A space configured only by genie_space_id takes its catalogs from the
    agent attribution in data_access/discovered_uc_tables.auto.tfvars.
    defer_unmapped (genie mode, whose draft carries no policies) leaves a
    space with no policy groups out of the sidecar instead of failing; the
    next full generate derives it.
    """
    import hcl2

    text = tfvars_path.read_text()
    try:
        cfg = hcl2.loads(text)
    except Exception as exc:
        raise ValueError(
            f"Cannot derive Genie ACLs: generated HCL is invalid: {exc}"
        ) from exc

    genie_cfgs = cfg.get("genie_space_configs") or {}
    if isinstance(genie_cfgs, list):
        genie_cfgs = genie_cfgs[0] if genie_cfgs else {}
    groups = cfg.get("groups") or {}
    if isinstance(groups, list):
        groups = groups[0] if groups else {}
    fgac_policies = cfg.get("fgac_policies") or []
    id_to_name = cfg.get("genie_space_id_to_name") or {}
    if isinstance(fgac_policies, list) and len(fgac_policies) == 1 and isinstance(fgac_policies[0], list):
        fgac_policies = fgac_policies[0]

    # Build space_name → set of catalogs from env.auto.tfvars or from tag_assignments
    space_catalogs: dict[str, set[str]] = {}
    user_acls: dict[str, list[str]] = {}
    tier_order: list[str] = []
    active_space_names: set[str] | None = None
    has_configured_spaces = False

    # Try to get uc_tables per space from env.auto.tfvars
    if env_tfvars_path and env_tfvars_path.exists():
        try:
            from agent_files import with_agents
            env_cfg = with_agents(env_tfvars_path, hcl2.loads(env_tfvars_path.read_text()))
            configured_spaces = env_cfg.get("genie_spaces") or []
            has_configured_spaces = bool(configured_spaces)
            tiers = env_cfg.get("access_tier_groups") or []
            if isinstance(tiers, list):
                tier_order = [tier for tier in tiers if isinstance(tier, str)]
            resolved_names: list[str] = []
            for space in configured_spaces:
                if isinstance(space, list):
                    space = space[0] if space else {}
                name = space.get("name", "") or id_to_name.get(
                    space.get("genie_space_id", ""), ""
                )
                if not name:
                    raise ValueError(
                        "Cannot derive Genie ACL: a genie_spaces[] entry has no "
                        "name and its genie_space_id has no canonical name mapping."
                    )
                resolved_names.append(name)
                if "acl_groups" in space:
                    acl = space["acl_groups"]
                    if acl is not None and (
                        not isinstance(acl, list) or not all(
                            isinstance(item, str) for item in acl
                        )
                    ):
                        raise ValueError(
                            f"User ACL for Genie space {name!r} must be a list "
                            "of group names (explicit [] means nobody)"
                        )
                    if acl is not None:
                        user_acls[name] = list(acl)
                tables = space.get("uc_tables") or []
                if isinstance(tables, list) and tables:
                    if isinstance(tables[0], list):
                        tables = tables[0]
                    cats = {t.split(".")[0] for t in tables if "." in t}
                    if cats:
                        space_catalogs[name] = cats
            duplicates = sorted({
                name for name in resolved_names if resolved_names.count(name) > 1
            })
            if duplicates:
                raise ValueError(
                    "Multiple Genie spaces resolve to the same canonical name: "
                    + ", ".join(repr(name) for name in duplicates)
                    + ". Set distinct names."
                )
            active_space_names = set(resolved_names)
            discovered_path = (
                env_tfvars_path.parent / "data_access" / "discovered_uc_tables.auto.tfvars"
            )
            if discovered_path.exists():
                table_agents = _validated_discovered_table_agents(
                    hcl2.loads(discovered_path.read_text()), discovered_path
                )
                discovered_catalogs: dict[str, set[str]] = {}
                for table, agents in table_agents.items():
                    for agent in agents:
                        if "." in table and agent in active_space_names:
                            discovered_catalogs.setdefault(agent, set()).add(
                                table.split(".")[0]
                            )
                for agent, cats in discovered_catalogs.items():
                    space_catalogs.setdefault(agent, cats)
        except ValueError:
            raise
        except Exception as exc:
            raise ValueError(
                f"Cannot derive Genie ACLs: environment HCL is invalid: {exc}"
            ) from exc

    # Build group → set of catalogs from fgac_policies
    group_catalogs: dict[str, set[str]] = {}
    for pol in fgac_policies:
        if isinstance(pol, list):
            pol = pol[0] if pol else {}
        # A treatment fallback borrows principals solely to ensure that a newly
        # classified column is masked.  It carries no model evidence that those
        # groups belong on this catalog, so it must not widen Genie/SELECT scope.
        if str(pol.get("comment", "")).startswith(
            ACL_NEUTRAL_FALLBACK_COMMENT
        ):
            continue
        catalog = pol.get("catalog") or pol.get("function_catalog") or ""
        if isinstance(catalog, list):
            catalog = catalog[0] if catalog else ""
        principals = pol.get("to_principals") or []
        if isinstance(principals, list) and principals:
            if isinstance(principals[0], list):
                principals = principals[0]
        for g in principals:
            group_catalogs.setdefault(g, set()).add(catalog)
        # Also include except_principals — they have elevated access
        except_p = pol.get("except_principals") or []
        if isinstance(except_p, list) and except_p:
            if isinstance(except_p[0], list):
                except_p = except_p[0]
        for g in except_p:
            group_catalogs.setdefault(g, set()).add(catalog)

    if reject_draft_acls:
        reject_unowned_draft_acls(tfvars_path, env_tfvars_path)

    # Every active space gets a sidecar entry. User-owned env ACLs win,
    # including explicit []; otherwise derive fresh from current policies.
    # Model-written ACL fields in genie_space_configs are never consulted.
    derived: dict[str, list[str]] = {}
    policy_derived_names: set[str] = set()
    candidate_names = (
        set(active_space_names)
        if active_space_names is not None
        else set(genie_cfgs)
    )
    for space_name in sorted(candidate_names):
        if space_name in user_acls:
            derived[str(space_name)] = user_acls[space_name]
            continue

        cats = space_catalogs.get(space_name, set())
        if not cats:
            raise ValueError(
                f"Cannot derive ACL for Genie space {space_name!r}: no mapped catalogs. "
                "Set acl_groups on this genie_spaces[] entry in env.auto.tfvars."
            )

        # Shared-catalog topology is ambiguous regardless of whether the draft
        # happened to emit recognizable account-group principals. Report the
        # ownership error before attempting policy-group resolution.
        for other_name in sorted(candidate_names):
            if other_name == space_name:
                continue
            shared_catalogs = cats & space_catalogs.get(other_name, set())
            if shared_catalogs:
                raise ValueError(
                    f"Cannot safely derive ACL for Genie space {space_name!r}: "
                    f"it shares catalog(s) {sorted(shared_catalogs)!r} with active "
                    f"space {other_name!r}. Catalog policies cannot distinguish "
                    "their table subsets. Set acl_groups on this genie_spaces[] "
                    "entry in env.auto.tfvars."
                )

        # Find groups that have policies on this space's catalogs
        space_groups = sorted({
            g for g, g_cats in group_catalogs.items()
            if g_cats & cats and g in groups
        })
        # access_tier_groups runs most- to least-privileged, so a tier above a
        # group the policies name is at least as entitled. Masks that list only
        # the masked tiers never name the full-access tier.
        ranked = [tier for tier in tier_order if tier in groups]
        named = [ranked.index(g) for g in space_groups if g in ranked]
        if named:
            space_groups = sorted(set(space_groups) | set(ranked[:max(named)]))

        if not space_groups and defer_unmapped:
            print(
                f"  NOTE: Genie ACL for {space_name!r} not derived yet (this draft has "
                "no access policies); the next full `make generate` derives it."
            )
            continue
        if not space_groups:
            raise ValueError(
                f"Cannot derive ACL for Genie space {space_name!r}: no policy groups "
                "map to its catalogs. Set acl_groups on this genie_spaces[] entry "
                "in env.auto.tfvars."
            )
        derived[str(space_name)] = space_groups
        policy_derived_names.add(str(space_name))

    # Catalog-scoped policies cannot distinguish table subsets belonging to two
    # active spaces in the same catalog. Any space derived from policy in that
    # topology must become an explicit user-owned ACL; already-explicit spaces
    # remain valid and are never blocked.
    all_active_names = sorted(candidate_names)
    for derived_name in sorted(policy_derived_names):
        for other_name in all_active_names:
            if other_name == derived_name:
                continue
            shared_catalogs = space_catalogs.get(derived_name, set()) & space_catalogs.get(
                other_name, set()
            )
            if shared_catalogs:
                raise ValueError(
                    f"Cannot safely derive ACL for Genie space {derived_name!r}: "
                    f"it shares catalog(s) {sorted(shared_catalogs)!r} with active "
                    f"space {other_name!r}. Catalog policies cannot distinguish "
                    "their table subsets. Set acl_groups on this genie_spaces[] "
                    "entry in env.auto.tfvars."
                )

    derived_path = tfvars_path.with_name(
        "genie_space_derived_acl_groups.auto.tfvars"
    )
    lines = [
        "# Tool-owned; resolved from env.auto.tfvars overrides or freshly derived policies.",
        f"genie_space_legacy_mode = {'false' if has_configured_spaces else 'true'}",
        "genie_space_derived_acl_groups = {",
    ]
    for space_name, acl_groups in derived.items():
        rendered = ", ".join(json.dumps(group) for group in acl_groups)
        lines.append(f"  {json.dumps(space_name)} = [{rendered}]")
    lines.append("}")
    rendered_text = "\n".join(lines) + "\n"
    if not derived_path.exists() or derived_path.read_text() != rendered_text:
        derived_path.write_text(rendered_text)
    return len(derived)


def reject_unowned_draft_acls(
    tfvars_path: Path,
    env_tfvars_path: Path | None,
) -> None:
    """Reject legacy ACL fields before any formatter can erase their intent."""
    import hcl2

    if not tfvars_path.exists() or not env_tfvars_path or not env_tfvars_path.exists():
        return
    try:
        cfg = hcl2.loads(tfvars_path.read_text())
        from agent_files import with_agents
        env_cfg = with_agents(env_tfvars_path, hcl2.loads(env_tfvars_path.read_text()))
    except Exception as exc:
        raise ValueError(f"Cannot inspect legacy Genie ACLs: invalid HCL: {exc}") from exc

    configured_spaces = env_cfg.get("genie_spaces") or []
    if not configured_spaces:
        return
    id_to_name = cfg.get("genie_space_id_to_name") or {}
    user_acl_names: set[str] = set()
    for space in configured_spaces:
        if not isinstance(space, dict) or space.get("acl_groups") is None:
            continue
        name = space.get("name") or id_to_name.get(space.get("genie_space_id", ""), "")
        if name:
            user_acl_names.add(name)

    genie_cfgs = cfg.get("genie_space_configs") or {}
    if not isinstance(genie_cfgs, dict):
        return
    for space_name, cfg_entry in genie_cfgs.items():
        if isinstance(cfg_entry, list):
            cfg_entry = cfg_entry[0] if cfg_entry else {}
        if not isinstance(cfg_entry, dict):
            continue
        draft_key = next(
            (key for key in ("acl_groups", "genie_acl_groups") if key in cfg_entry),
            None,
        )
        if draft_key and space_name not in user_acl_names:
            raise ValueError(
                f"Genie space {space_name!r} has legacy draft {draft_key}="
                f"{cfg_entry[draft_key]!r}. Move this value to the matching "
                "genie_spaces[] entry in env.auto.tfvars (use [] for nobody), "
                "then remove it from generated/abac.auto.tfvars."
            )


def autofix_missing_genie_space_entries(tfvars_path: Path, auth_cfg: dict) -> int:
    """Ensure each configured Genie agent has a genie_space_configs entry."""
    configured_spaces = auth_cfg.get("genie_spaces", []) or []
    if not configured_spaces or not tfvars_path.exists():
        return 0

    try:
        import hcl2
        parsed = hcl2.loads(tfvars_path.read_text())
    except Exception:
        return 0

    genie_cfgs = parsed.get("genie_space_configs") or {}
    if isinstance(genie_cfgs, list):
        genie_cfgs = genie_cfgs[0] if genie_cfgs else {}
    genie_cfgs = dict(genie_cfgs)

    added = 0
    for space in configured_spaces:
        if isinstance(space, list):
            space = space[0] if space else {}
        if not isinstance(space, dict):
            continue
        name = str(space.get("name") or "").strip()
        if not name or name in genie_cfgs:
            continue
        genie_cfgs[name] = {}
        added += 1
        print(f"  [AUTOFIX] Added missing genie_space_configs entry for '{name}'")

    if not added:
        return 0

    text = tfvars_path.read_text()
    text = remove_hcl_top_level_block(text, "genie_space_configs")
    text = text.rstrip() + "\n\n" + format_genie_space_configs_hcl(genie_cfgs) + "\n"
    tfvars_path.write_text(text)
    return added
