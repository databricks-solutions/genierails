"""shared/VERSION is the one product version: the SDK user agent and the changelog agree with it."""

import re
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
