#!/usr/bin/env python3
"""Validate DEST_CATALOG_MAP against source catalogs.

Extracts source catalogs from env.auto.tfvars (uc_tables) or falls back
to generated/data_access abac.auto.tfvars (tag_assignments).

A catalog mapped to itself is refused unless the destination env (the
optional third argument) sets allow_identity_catalog_map = true.

Usage:
    python validate_catalog_map.py <source_env_dir> <dest_catalog_map> [<dest_env_dir>]
"""
import sys
import os

from pathlib import Path

SHARED_ROOT = Path(__file__).resolve().parent.parent
if not __package__:  # run by path: python3 shared/scripts/<name>.py; scripts.* needs shared/
    _SHARED_DIR = str(Path(__file__).resolve().parents[1])
    if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
        sys.path.insert(0, _SHARED_DIR)
from scripts import _shared_path  # noqa: E402
_shared_path.ensure()

from scripts.footprint import FootprintError, resolve_footprint

try:
    from scripts.hcl2_guard import import_hcl2
except ImportError:
    print("ERROR: python-hcl2 required")
    sys.exit(2)

hcl2 = import_hcl2()


def main():
    if len(sys.argv) < 3:
        print(f"Usage: {sys.argv[0]} <source_env_dir> <dest_catalog_map> [<dest_env_dir>]")
        sys.exit(2)

    source_env_dir = sys.argv[1]
    dest_catalog_map = sys.argv[2]
    dest_env_file = Path(sys.argv[3]) / "env.auto.tfvars" if len(sys.argv) > 3 else None

    # Extract catalogs from the effective environment footprint.
    try:
        tables = resolve_footprint(source_env_dir)
    except FootprintError as exc:
        print(f"ERROR: {exc}")
        sys.exit(1)
    src_cats = sorted(set(
        t.split(".")[0] for t in tables if t.count(".") >= 2
    ))

    # Fallback: extract catalogs from generated or data_access abac.auto.tfvars
    if not src_cats:
        for subdir in ["generated", "data_access"]:
            abac_path = os.path.join(source_env_dir, subdir, "abac.auto.tfvars")
            if not os.path.exists(abac_path):
                continue
            try:
                gcfg = hcl2.load(open(abac_path))
                src_cats = sorted(set(
                    ta.get("entity_name", "").split(".")[0]
                    for ta in gcfg.get("tag_assignments", [])
                    if ta.get("entity_name", "").count(".") >= 2
                ) - {""})
            except Exception:
                continue
            if src_cats:
                break

    # Parse the catalog map
    pairs = {}
    for pair in dest_catalog_map.split(","):
        if "=" in pair:
            k, v = pair.split("=", 1)
            pairs[k.strip()] = v.strip()

    # Refused before anything is written; only the destination can opt in.
    from scripts.saved_settings import _load, identity_catalog_map_error

    try:
        dest_cfg = _load(dest_env_file) if dest_env_file else {}
    except ValueError as exc:
        print(f"ERROR: {exc}")
        sys.exit(1)
    identity = identity_catalog_map_error(pairs, dest_cfg, "DEST_CATALOG_MAP", dest_env_file)
    if identity:
        print(f"ERROR: {identity}")
        sys.exit(1)

    if not src_cats:
        print(
            "ERROR: no tables found for source environment; run "
            f"`make generate ENV={Path(source_env_dir).name}` first"
        )
        sys.exit(1)

    # Validate
    missing = [c for c in src_cats if c not in pairs]
    extra = [k for k in pairs if k not in src_cats]

    if missing:
        print(f"ERROR: DEST_CATALOG_MAP is missing mappings for: {', '.join(missing)}")
        print(f"       Detected source catalogs: {', '.join(src_cats)}")
        sys.exit(1)

    if extra:
        print(f"ERROR: DEST_CATALOG_MAP references unknown source catalogs: {', '.join(extra)}")
        print(f"       Check for typos. Detected source catalogs: {', '.join(src_cats)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
