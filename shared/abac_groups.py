"""IdP group preflight for the consume-by-default path.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

# ---------------------------------------------------------------------------
# IdP group preflight (consume-by-default)
#
# GenieRails consumes existing IdP-synced access-tier groups by default and does
# not mint them. Before we hand a group->tier mapping to Terraform, verify every
# referenced group actually exists as an account-level (IdP-synced) group, so a
# typo or an un-synced group fails loudly here instead of silently producing a
# grant that matches nobody.
# ---------------------------------------------------------------------------
class GroupPreflightError(RuntimeError):
    """Raised when a referenced access-tier group is not synced from the IdP."""


def find_missing_idp_groups(referenced, existing) -> list[str]:
    """Return the referenced group names that are absent from ``existing``.

    Pure helper: comparison is exact on display name. ``existing`` is any
    iterable of account-level group display names. Order and de-duplication of
    the returned list follow first appearance in ``referenced``.
    """
    existing_set = {g for g in existing if g}
    missing: list[str] = []
    seen: set[str] = set()
    for name in referenced:
        if name and name not in existing_set and name not in seen:
            missing.append(name)
            seen.add(name)
    return missing
