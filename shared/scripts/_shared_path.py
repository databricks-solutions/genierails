"""The one sys.path bootstrap for the code under shared/.

GenieRails runs its Python by path (``python3 shared/scripts/x.py`` from make,
Terraform local-exec, the scheduled governance job and CI), and nothing is
pip-installed. Run that way, only the script's own directory is on sys.path, so
``from scripts.x import ...`` and the flat ``import state_layout`` /
``import group_map`` style imports need shared/ and shared/scripts there.

A module that needs them imports this helper only as ``scripts._shared_path``
(never flat, so there is exactly one module object) and calls ensure() where it
needs the roots. Run by path, ``scripts`` isn't importable yet, so the
module's bootstrap first puts shared/ on sys.path itself, deduplicated the way
ensure() is::

    if not __package__:  # run by path
        _SHARED_DIR = str(Path(__file__).resolve().parents[1])
        if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
            sys.path.insert(0, _SHARED_DIR)
    from scripts import _shared_path
    _shared_path.ensure()

Importing this module has no side effects. Tests get the same two directories
from the pytest ``pythonpath`` setting in pyproject.toml.
"""
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
SHARED = SCRIPTS.parent


def _resolved(entry: str) -> str:
    try:
        return str(Path(entry or ".").resolve())
    except (OSError, RuntimeError):
        return entry


def ensure() -> None:
    """Put shared/ and shared/scripts at the front of sys.path unless already on it.

    Entries are compared resolved, so /tmp/x and /private/tmp/x (macOS) or a
    symlinked checkout count as the same directory and aren't added twice.
    """
    present = {_resolved(entry) for entry in sys.path}
    for path in (SHARED, SCRIPTS):
        if str(path) not in present:
            sys.path.insert(0, str(path))
