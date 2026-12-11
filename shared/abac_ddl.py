"""DDL loading, table refs and footprint scoping of fetched DDL.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
import sys
from pathlib import Path


def load_ddl_files(ddl_dir: Path) -> str:
    """Read all .sql files from ddl_dir and concatenate them."""
    sql_files = sorted(ddl_dir.glob("*.sql"))
    if not sql_files:
        print(f"ERROR: No .sql files found in {ddl_dir}")
        print("  Place your CREATE TABLE / DESCRIBE TABLE DDL in .sql files there.")
        sys.exit(1)

    parts = []
    for f in sql_files:
        content = f.read_text().strip()
        if content:
            parts.append(f"-- Source: {f.name}\n{content}")
            print(f"  Loaded DDL: {f.name} ({len(content)} chars)")

    combined = "\n\n".join(parts)
    print(f"  Total DDL: {len(combined)} chars from {len(sql_files)} file(s)\n")
    return combined


def _parse_table_ref(ref: str) -> tuple[str, str, str]:
    """Parse 'catalog.schema.table' or 'catalog.schema.*' into parts."""
    parts = ref.split(".")
    if len(parts) != 3:
        print(f"ERROR: Invalid table reference '{ref}'")
        print("  Expected format: catalog.schema.table or catalog.schema.*")
        sys.exit(1)
    return parts[0], parts[1], parts[2]


def format_table_info(table_info) -> str:
    """Format a TableInfo object into CREATE TABLE DDL text."""
    full_name = table_info.full_name
    lines = [f"-- Table: {full_name}"]
    lines.append(f"CREATE TABLE {full_name} (")
    if table_info.columns:
        col_parts = []
        for col in table_info.columns:
            type_text = col.type_text or "STRING"
            part = f"  {col.name} {type_text}"
            if col.comment:
                safe = col.comment.replace("'", "''")
                part += f" COMMENT '{safe}'"
            col_parts.append(part)
        lines.append(",\n".join(col_parts))
    lines.append(");")
    if table_info.comment:
        lines.append(f"-- Table comment: {table_info.comment}")
    return "\n".join(lines)


def _normalize_footprint_table(value: str) -> str:
    """Return a stable three-part table identifier, or an empty string."""
    value = (value or "").strip().strip("`\"")
    value = ".".join(part.strip("`\"") for part in value.split("."))
    return value if len(value.split(".")) == 3 else ""


def footprint_table_refs(footprint: list[dict]) -> list[str]:
    """Return the canonical table list consumed by fetch/classification paths."""
    return [entry["table"] for entry in footprint if entry.get("table")]


def footprint_contains_column(footprint: list[dict], column_fqn: str) -> bool:
    """Whether a classified column belongs to the coverage denominator."""
    parts = column_fqn.split(".")
    if len(parts) != 4:
        return False
    table, column = ".".join(parts[:3]).lower(), parts[3].lower()
    for entry in footprint:
        footprint_table = str(entry.get("table") or "").lower()
        if footprint_table.endswith(".*") and table.startswith(footprint_table[:-1]):
            return True
        if footprint_table == table:
            columns = [str(value).lower() for value in (entry.get("columns") or [])]
            if not columns or column in columns:
                return True
    return False


def scope_ddl_to_footprint(ddl_text: str, footprint: list[dict]) -> str:
    """Restrict fetched DDL columns to the canonical footprint when explicit."""
    explicit: dict[str, set[str]] = {}
    for item in footprint:
        if item.get("table") and item.get("columns"):
            table = str(item["table"]).lower()
            explicit.setdefault(table, set()).update(
                str(column).lower() for column in item["columns"]
            )
    whole_tables = {
        str(item["table"]).lower()
        for item in footprint if item.get("table") and not item.get("columns")
    }
    if not explicit:
        return ddl_text
    pattern = re.compile(
        r"(CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+([\w.`]+)\s*\()(.*?)(\)\s*;)",
        re.IGNORECASE | re.DOTALL,
    )

    def replace(match: re.Match) -> str:
        table = ".".join(part.strip("`") for part in match.group(2).split(".")).lower()
        if table in whole_tables or any(
            name.endswith(".*") and table.startswith(name[:-1])
            for name in whole_tables | set(explicit)
        ):
            return match.group(0)
        wanted = explicit.get(table)
        if not wanted:
            return match.group(0)
        kept = []
        for line in match.group(3).splitlines():
            name = line.strip().lstrip(",").split(None, 1)[0].strip("`,") if line.strip() else ""
            if name.lower() in wanted:
                kept.append(line)
        if kept:
            kept[-1] = re.sub(r",\s*$", "", kept[-1])
        body = "\n" + "\n".join(kept) + "\n"
        return match.group(1) + body + match.group(4)

    return pattern.sub(replace, ddl_text)


def _organize_ddl_by_catalog(ddl_text: str) -> str:
    """Organize DDL text with catalog section headers.

    When DDL spans multiple catalogs, adds clear headers so the LLM
    tracks all catalogs and doesn't "forget" one in its output.
    Single-catalog DDL is returned as a plain code block unchanged.
    """
    # Parse catalog names from CREATE TABLE / DESCRIBE TABLE statements
    catalog_blocks: dict[str, list[str]] = {}
    current_block: list[str] = []
    current_catalog = ""

    for line in ddl_text.split("\n"):
        # Detect table statements like "CREATE ... TABLE catalog.schema.table"
        # or "-- Table: catalog.schema.table" from DESCRIBE output
        m = re.match(r"(?:CREATE\s.*TABLE\s+|--\s*Table:\s*)(\w+)\.\w+\.\w+", line, re.IGNORECASE)
        if m:
            if current_block and current_catalog:
                catalog_blocks.setdefault(current_catalog, []).append("\n".join(current_block))
            current_catalog = m.group(1)
            current_block = [line]
        else:
            current_block.append(line)

    if current_block and current_catalog:
        catalog_blocks.setdefault(current_catalog, []).append("\n".join(current_block))

    # Single catalog or no catalog detected: return as-is
    if len(catalog_blocks) <= 1:
        return f"```sql\n{ddl_text}\n```"

    # Multiple catalogs: add section headers
    parts = []
    for catalog, blocks in catalog_blocks.items():
        table_count = len(blocks)
        parts.append(f"#### CATALOG: {catalog} ({table_count} table{'s' if table_count != 1 else ''})")
        parts.append(f"**You MUST generate tag_assignments and fgac_policies for ALL tables in this catalog.**\n")
        joined = "\n\n".join(blocks)
        parts.append(f"```sql\n{joined}\n```")
    return "\n\n".join(parts)
