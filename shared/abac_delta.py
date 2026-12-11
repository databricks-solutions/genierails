"""generate --delta helpers: validating and merging delta tag assignments and
removing stale ones.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path


# ---------------------------------------------------------------------------
# Delta mode helpers (incremental schema-drift classification)
# ---------------------------------------------------------------------------

def validate_delta_assignments(
    assignments: list[dict],
    governed: dict[str, list[str]],
    drifted_columns: set[str],
) -> list[str]:
    """Validate LLM-generated tag_assignments against the governed key/value universe.

    Returns a list of error messages (empty if all valid).
    """
    errors = []
    for ta in assignments:
        key = ta.get("tag_key", "")
        value = ta.get("tag_value", "")
        entity = ta.get("entity_name", "")

        if key not in governed:
            errors.append(f"Unknown tag_key '{key}' (allowed: {sorted(governed.keys())})")
        elif value not in governed[key]:
            errors.append(f"Unknown tag_value '{value}' for key '{key}' (allowed: {governed[key]})")

        if entity not in drifted_columns:
            errors.append(f"entity_name '{entity}' is not in the set of drifted columns")

    return errors


def merge_delta_assignments(tfvars_path: Path, new_assignments: list[dict]) -> int:
    """Append new tag_assignments to an existing abac.auto.tfvars file.

    Deduplicates by (entity_type, entity_name, tag_key). Returns the count of
    assignments actually added.
    """
    text = tfvars_path.read_text()

    existing_keys: set[str] = set()
    for m in re.finditer(
        r'entity_type\s*=\s*"([^"]+)"[^}]*?entity_name\s*=\s*"([^"]+)"[^}]*?tag_key\s*=\s*"([^"]+)"',
        text, re.DOTALL,
    ):
        existing_keys.add((m.group(1), m.group(2), m.group(3)))

    to_add = []
    for ta in new_assignments:
        dedup_key = (ta["entity_type"], ta["entity_name"], ta["tag_key"])
        if dedup_key not in existing_keys:
            to_add.append(ta)
            existing_keys.add(dedup_key)

    if not to_add:
        return 0

    blocks = []
    for ta in to_add:
        blocks.append(
            "  {\n"
            f'    entity_type = "{ta["entity_type"]}"\n'
            f'    entity_name = "{ta["entity_name"]}"\n'
            f'    tag_key     = "{ta["tag_key"]}"\n'
            f'    tag_value   = "{ta["tag_value"]}"\n'
            "  },"
        )
    insert_text = "\n".join(blocks)

    # Find the closing ] of the tag_assignments list specifically.
    ta_match = re.search(r'tag_assignments\s*=\s*\[', text)
    if ta_match:
        start = ta_match.end()
        depth = 1
        i = start
        while i < len(text) and depth > 0:
            if text[i] == "[":
                depth += 1
            elif text[i] == "]":
                depth -= 1
            i += 1
        closing = i - 1  # position of the matching ]
        before_close = text[:closing].rstrip()
        if not before_close.endswith(","):
            before_close += ","
        text = before_close + "\n" + insert_text + "\n" + text[closing:]
    else:
        text += f"\ntag_assignments = [\n{insert_text}\n]\n"

    tfvars_path.write_text(text)
    return len(to_add)


def remove_stale_assignments(tfvars_path: Path, stale_entities: list[str]) -> int:
    """Remove tag_assignment blocks whose entity_name is in stale_entities.

    Returns the count of blocks removed.
    """
    if not stale_entities:
        return 0

    text = tfvars_path.read_text()
    removed = 0

    for entity in stale_entities:
        pattern = re.compile(
            r'entity_name\s*=\s*"' + re.escape(entity) + r'"'
        )
        while True:
            m = pattern.search(text)
            if not m:
                break
            pos = m.start()
            block_start = None
            i = pos - 1
            while i >= 0:
                if text[i] == "{":
                    block_start = i
                    break
                i -= 1
            if block_start is None:
                break
            block_end = None
            depth = 1
            j = pos
            while j < len(text):
                if text[j] == "{":
                    depth += 1
                elif text[j] == "}":
                    depth -= 1
                    if depth == 0:
                        block_end = j + 1
                        break
                j += 1
            if block_end is None:
                break
            trail = block_end
            while trail < len(text) and text[trail] in (" ", "\t"):
                trail += 1
            if trail < len(text) and text[trail] == ",":
                trail += 1
            while trail < len(text) and text[trail] in ("\n", "\r"):
                trail += 1
            text = text[:block_start] + text[trail:]
            removed += 1

    if removed:
        tfvars_path.write_text(text)
    return removed
