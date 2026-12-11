"""shared/VERSION is the one product version: the SDK user agent and the changelog agree with it."""

import re
import shutil
import subprocess
import sys
from pathlib import Path

import deploy_masking_functions
import generate_abac

SHARED = Path(__file__).resolve().parents[1]
VERSION = (SHARED / "VERSION").read_text().strip()


def test_version_file_is_a_release_number():
    assert re.fullmatch(r"\d+\.\d+\.\d+", VERSION), VERSION


def test_product_version_reads_the_version_file():
    assert generate_abac.PRODUCT_VERSION == VERSION
    assert deploy_masking_functions.PRODUCT_VERSION == VERSION


def test_changelog_latest_release_is_the_version_file():
    changelog = (SHARED.parent / "CHANGELOG.md").read_text()
    releases = re.findall(r"^## \[(\d+\.\d+\.\d+)\]", changelog, re.M)
    assert releases and releases[0] == VERSION, releases[:1]


def test_product_version_is_unknown_without_a_version_file(tmp_path):
    """Intentional: PRODUCT_VERSION only labels the SDK user agent, so a copy of the
    script without shared/VERSION beside it (tests and tools copy single scripts)
    reports "unknown" instead of failing to import."""
    for name in ("deploy_masking_functions.py", "masking_sql_blocks.py", "sql_tokenizer.py"):
        shutil.copy(SHARED / name, tmp_path / name)
    assert not (tmp_path / "VERSION").exists()
    result = subprocess.run(
        [sys.executable, "-c", "import deploy_masking_functions as d; print(d.PRODUCT_VERSION)"],
        cwd=tmp_path, capture_output=True, text=True, check=True,
    )
    assert result.stdout.strip().splitlines()[-1] == "unknown"
