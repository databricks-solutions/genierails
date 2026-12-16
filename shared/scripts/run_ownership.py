"""Which account/metastore objects an integration-test run may delete.

The integration tests run in a SHARED Databricks account: other teams' groups
and tag policies live next to ours. Cleanup therefore never deletes by a broad
name pattern (``Title_Case`` groups, ``snake_case`` tag keys, ``dev_*``
catalogs). It deletes only what this run provably owns:

* Account-scoped names (groups, tag policies) are owned when they end with
  ``_<run suffix>``: the run's random hex ID, which ``_suffix_account_names``
  appends to every generated group name and tag policy key.
* Metastore-scoped objects (catalogs, FGAC policies, tag assignments) are owned
  only when the workspace is attached to the metastore this run provisioned.

With no valid run suffix nothing is owned: a missing ID deletes nothing,
never everything.
"""
from __future__ import annotations

import re
from typing import Iterable

# A run suffix is lowercase hex: provision_test_env.py's uuid4().hex[:10] cut to
# 6 characters, or os.urandom(3).hex(). Shorter or non-hex values ("", "a",
# "dev") would match other teams' names, so they are rejected.
_SUFFIX_RE = re.compile(r"^[0-9a-f]{6,}$")


def valid_run_suffix(suffix: str | None) -> bool:
    """True when ``suffix`` is specific enough to identify one run's names."""
    return bool(suffix) and bool(_SUFFIX_RE.match(suffix))


def owned_by_run(name: str | None, suffix: str | None) -> bool:
    """True only for ``<stem>_<suffix>`` with a non-empty stem and a valid suffix."""
    if not name or not valid_run_suffix(suffix):
        return False
    tail = f"_{suffix}"
    return name.endswith(tail) and len(name) > len(tail)


def partition_owned(names: Iterable[str], suffix: str | None) -> tuple[list[str], list[str]]:
    """Split ``names`` into (owned by this run, not provably owned → skip)."""
    owned: list[str] = []
    skipped: list[str] = []
    for name in names:
        (owned if owned_by_run(name, suffix) else skipped).append(name)
    return owned, skipped


def metastore_owned_by_run(current_metastore_id: str | None, provisioned_metastore_id: str | None) -> bool:
    """True when the workspace's metastore is the one this run provisioned."""
    return bool(current_metastore_id) and bool(provisioned_metastore_id) and (
        current_metastore_id == provisioned_metastore_id)
