"""The one sys.path bootstrap for the code under shared/.

GenieRails runs its Python by path (``python3 shared/scripts/x.py`` from make,
Terraform local-exec, the scheduled governance job and CI), and nothing is
pip-installed. Run that way, only the script's own directory is on sys.path, so
``from scripts.x import ...`` and the flat ``import state_layout`` /
``import group_map`` style imports need shared/ and shared/scripts there.

A module that needs them imports this helper (``from . import _shared_path``
when imported as ``scripts.<name>``, ``import _shared_path`` when run by path)
and calls ensure() where it needs them. Importing this module has no side
effects. Tests get the same two directories from the pytest ``pythonpath``
setting in pyproject.toml.
"""
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
SHARED = SCRIPTS.parent


def ensure() -> None:
    """Put shared/ and shared/scripts at the front of sys.path unless already on it."""
    for path in (SHARED, SCRIPTS):
        if str(path) not in sys.path:
            sys.path.insert(0, str(path))
