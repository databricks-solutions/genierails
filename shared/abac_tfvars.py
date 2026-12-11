"""tfvars loading and the persisted discovered_uc_tables footprint.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import json
import os
from pathlib import Path


def _load_tfvars(path: Path, label: str, *, strict: bool = False) -> dict:
    """Load a single .tfvars file. Returns empty dict if not found."""
    if not path.exists():
        return {}
    from scripts.hcl2_guard import import_hcl2

    hcl2 = import_hcl2()
    try:
        with open(path) as f:
            cfg = hcl2.load(f)
        non_empty = {k: v for k, v in cfg.items() if v}
        if non_empty:
            print(f"  Loaded {label} from: {path}")
        return cfg
    except Exception as e:
        if path.name != "auth.auto.tfvars" and label != "credentials":
            message = f"Failed to parse {label} file {path}: {e}"
            if strict:
                raise ValueError(message) from e
            print(f"  WARNING: {message}")
            return {}
    # Auth files: raised outside the handler with no parser text, which can echo a
    # malformed secret (also via __context__).
    message = f"Failed to parse {label} file {path}: not valid HCL"
    if strict:
        raise ValueError(message) from None
    print(f"  WARNING: {message}")
    return {}


def persist_discovered_uc_tables(
    path: Path,
    tables: list[str],
    *,
    table_agents: dict[str, list[str]] | None = None,
    merge_existing: bool = False,
) -> tuple[list[str], list[str], list[str]]:
    """Atomically persist the tool-owned Genie table footprint."""
    existing_cfg = _load_tfvars(
        path, "previously discovered UC tables", strict=True
    )
    existing = _validated_discovered_uc_tables(existing_cfg, path)
    existing_agents = _validated_discovered_table_agents(existing_cfg, path)
    current_agents = _validated_discovered_table_agents(
        {"discovered_table_agents": table_agents or {}}, path
    )
    current = list(dict.fromkeys(str(table) for table in tables if table))
    current = list(dict.fromkeys(current + list(current_agents)))
    desired = list(dict.fromkeys(existing + current)) if merge_existing else current
    if merge_existing:
        desired_agents = {
            table: list(dict.fromkeys(
                existing_agents.get(table, []) + current_agents.get(table, [])
            ))
            for table in desired
            if table in existing_agents or table in current_agents
        }
    else:
        desired_agents = {
            table: current_agents[table]
            for table in desired
            if table in current_agents
        }

    existing_set = set(existing)
    desired_set = set(desired)
    added = [table for table in desired if table not in existing_set]
    already_present = [table for table in desired if table in existing_set]
    disappeared = [table for table in existing if table not in desired_set]

    print("\n  Discovered UC table persistence:")
    for label, values in (
        ("added", added),
        ("already present", already_present),
        ("disappeared", disappeared),
    ):
        print(f"    {label}: {', '.join(values) if values else '(none)'}")

    rendered = "# Tool-owned: refreshed by make generate; do not edit manually.\n"
    rendered += "discovered_uc_tables = [\n"
    rendered += "".join(f"  {json.dumps(table)},\n" for table in desired)
    rendered += "]\n"
    rendered += "\n# Table FQN -> Genie agents that expose it.\n"
    rendered += "discovered_table_agents = {\n"
    for table, agents in desired_agents.items():
        rendered += f"  {json.dumps(table)} = {json.dumps(agents)}\n"
    rendered += "}\n"
    if path.exists() and path.read_text() == rendered:
        path.chmod(0o644)
        print(f"    unchanged: {path}")
        return added, already_present, disappeared

    path.parent.mkdir(parents=True, exist_ok=True)
    import tempfile
    with tempfile.NamedTemporaryFile(
        mode="w", dir=path.parent, prefix=f".{path.name}.", delete=False
    ) as tmp:
        tmp.write(rendered)
        tmp.flush()
        os.fsync(tmp.fileno())
        tmp_path = Path(tmp.name)
    os.replace(tmp_path, path)
    path.chmod(0o644)
    print(f"    wrote: {path}")
    return added, already_present, disappeared


def preserve_discovered_tables_for_incomplete_run(
    path: Path, tables: list[str], footprint_entries: list
) -> list[str]:
    """Keep persisted tables governed and put them back in the masking footprint."""
    cfg = _load_tfvars(path, "previously discovered UC tables", strict=True)
    preserved = _validated_discovered_uc_tables(cfg, path)
    agents = _validated_discovered_table_agents(cfg, path)
    if preserved and not agents:
        print(
            "  WARNING: legacy discovered_uc_tables has no agent attribution; "
            "SELECT grants fall back to all access principals until generate re-derives it."
        )
    tables[:] = list(dict.fromkeys(tables + preserved))
    footprint_entries.extend(
        table for table in preserved if table not in footprint_entries
    )
    return preserved


def _validated_discovered_uc_tables(cfg: dict, path: Path) -> list[str]:
    """Return deduplicated persisted tables or reject malformed grant input."""
    discovered_value = cfg.get("discovered_uc_tables", [])
    if not isinstance(discovered_value, list):
        raise ValueError(
            f"Invalid discovered_uc_tables in {path}: expected a list"
        )
    if any(not isinstance(table, str) for table in discovered_value):
        raise ValueError(
            f"Invalid discovered_uc_tables in {path}: every entry must be a string"
        )
    return list(dict.fromkeys(discovered_value))


def _validated_discovered_table_agents(cfg: dict, path: Path) -> dict[str, list[str]]:
    """Return validated table-to-agent facts from the environment-local file."""
    value = cfg.get("discovered_table_agents", {})
    if not isinstance(value, dict):
        raise ValueError(
            f"Invalid discovered_table_agents in {path}: expected a map"
        )
    normalized: dict[str, list[str]] = {}
    for table, agents in value.items():
        if not isinstance(table, str) or not isinstance(agents, list) or any(
            not isinstance(agent, str) for agent in agents
        ):
            raise ValueError(
                f"Invalid discovered_table_agents in {path}: expected string table keys "
                "and lists of agent-name strings"
            )
        normalized[table] = list(dict.fromkeys(agents))
    return normalized
