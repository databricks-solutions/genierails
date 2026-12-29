"""Where the integration-test runners keep provisioned test-environment state.

provision_test_env.py writes the state file; run_integration_tests.py,
run_parallel_tests.py and setup_test_data.py read it. It records live
resources (workspace, metastore, storage, run ID) that teardown must find.

It lives in the repo-root ``.genierails-state/`` (ignored by the root
.gitignore), never under ``shared/``: release_gate.py's clean check refuses
any ignored file under shared/ that isn't a cache (it is not in the code
fingerprint), so a state file in shared/scripts/ made every ``make rehearse``
and ``make release-plan`` in the checkout refuse.

Files written by older versions sit at ``shared/scripts/.test_env_state.*.json``.
``migrate_legacy`` moves one to its new place, or refuses when both exist; an
old file is never ignored, since it may be the only record of live resources.
"""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
STATE_DIR = REPO_ROOT / ".genierails-state"
LEGACY_DIR = SCRIPT_DIR
PREFIX = "test_env_state"


class StateMigrationError(RuntimeError):
    """An old-location state file can't be moved to the new location."""


def state_file(cloud: str, *qualifiers: str) -> Path:
    """``.genierails-state/test_env_state.<cloud>[.<qualifier>...].json`` at the repo root."""
    return STATE_DIR / (".".join((PREFIX, cloud, *qualifiers)) + ".json")


def legacy_state_file(path: Path) -> Path | None:
    """The pre-move location of a state file at the default location, else None."""
    path = Path(path)
    if path.parent != STATE_DIR or not path.name.startswith(PREFIX + ".") or path.suffix != ".json":
        return None
    return LEGACY_DIR / ("." + path.name)


def _exists(path: Path) -> bool:
    return path.exists() or path.is_symlink()


def migrate_legacy(path: Path, *, out=None) -> Path:
    """Move ``path``'s old-location file to ``path`` (once); return ``path``.

    No old file (or ``path`` isn't at the default location): nothing to do.
    Both present: refuse, naming both, since either may record live resources.
    """
    path = Path(path)
    legacy = legacy_state_file(path)
    if legacy is None or not _exists(legacy):
        return path
    if not legacy.is_file():
        raise StateMigrationError(
            f"old integration-test state {legacy} exists but is not a regular file; "
            f"move its contents to {path} by hand, or delete it, then re-run")
    if _exists(path):
        raise StateMigrationError(
            f"two integration-test state files exist: {legacy} (old location, under shared/) and {path}. "
            "Each may record live test resources that teardown must find, so neither is ignored. "
            "Compare their workspace_id and run_id: tear down the environment the old one records "
            f"(copy it over {path} and run provision_test_env.py teardown), or delete it if that "
            "environment is already gone, then re-run")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(legacy, path)  # never replaces a file that appeared meanwhile
    except FileExistsError:
        return migrate_legacy(path, out=out)  # raced: report both
    except OSError:  # no hard links here (another filesystem): a plain move
        shutil.move(str(legacy), str(path))
    else:
        legacy.unlink()
    print(f"NOTE: moved integration-test state {legacy} -> {path} (it no longer lives under shared/, "
          "where it made make rehearse and make release-plan refuse a dirty checkout)",
          file=out or sys.stderr)
    return path
