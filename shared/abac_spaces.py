"""Per-agent folders under generated/spaces/: keys, bootstrap stubs and canonical
space names.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import re
from pathlib import Path


def sanitize_space_key(name: str) -> str:
    """Convert a human-readable space name to a safe directory/Terraform key.

    Mirrors the sanitization applied in Terraform locals:
      'Finance Analytics' -> 'finance_analytics'
      'Exec Dashboard (Q1)' -> 'exec_dashboard_q1'
    """
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


_BOOTSTRAP_MARKER = "# Bootstrapped by full generation."


class SpaceFolderError(Exception):
    """The per-agent folders under generated/spaces/ can't be chosen safely."""


class SpaceFolder:
    """Where one agent's per-space draft lives: generated/spaces/<key>/."""

    def __init__(self, name: str, space_id: str, key: str, config: dict | None):
        self.name = name            # canonical name (genie_space_configs key)
        self.space_id = space_id
        self.key = key
        self.config = config
        # Sibling folders to drop if they are only a bootstrap stub.
        self.stale_keys: list[str] = []


def _is_bootstrap_stub(space_dir: Path) -> bool:
    """True if space_dir holds nothing but a bootstrap-written abac.auto.tfvars."""
    try:
        return (
            [p.name for p in space_dir.iterdir()] == ["abac.auto.tfvars"]
            and _BOOTSTRAP_MARKER in (space_dir / "abac.auto.tfvars").read_text()
        )
    except OSError:
        return False


def _bootstrap_stub_owner(space_dir: Path) -> str | None:
    """The agent name a bootstrap stub was written for (None if not a stub)."""
    if not _is_bootstrap_stub(space_dir):
        return None
    m = re.search(r"^# Per-space config for: (.*)$", (space_dir / "abac.auto.tfvars").read_text(), re.M)
    return m.group(1) if m else None


def _has_real_content(space_dir: Path) -> bool:
    """Anything beyond an empty folder or a bootstrap stub (e.g. a SPACE= draft)."""
    try:
        return space_dir.is_dir() and any(space_dir.iterdir()) and not _is_bootstrap_stub(space_dir)
    except OSError:
        return False


def _remove_bootstrap_stub(space_dir: Path) -> None:
    if _is_bootstrap_stub(space_dir):
        try:
            (space_dir / "abac.auto.tfvars").unlink()
            space_dir.rmdir()
        except OSError:
            pass


def _describe(folder: "SpaceFolder") -> str:
    return f"{folder.name!r} ({folder.space_id or 'new'})"


def canonical_space_name(space: dict, id_to_name: dict) -> str:
    """The name a genie_spaces entry is keyed by (mirrors Terraform's
    canonical_space_names): its name, else the imported title recorded in
    genie_space_id_to_name, else its raw genie_space_id."""
    space_id = space.get("genie_space_id") or ""
    return space.get("name") or (id_to_name.get(space_id) if space_id else "") or space_id


def load_genie_space_id_to_name(tfvars_path: Path) -> dict:
    """genie_space_id_to_name from a generated abac.auto.tfvars ({} if absent)."""
    try:
        import hcl2
        id_to_name = hcl2.loads(tfvars_path.read_text()).get("genie_space_id_to_name") or {}
    except Exception:
        return {}
    if isinstance(id_to_name, list):
        id_to_name = id_to_name[0] if id_to_name and isinstance(id_to_name[0], dict) else {}
    return id_to_name if isinstance(id_to_name, dict) else {}
