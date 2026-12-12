"""The aws/ and azure/ CI samples stay copies of each other.

Every pipeline sample ships twice, once per cloud, so customers copy one file
with no templating step. The copies must not drift: after the allowlisted
cloud-name occurrences (CLOUD_NAME_SITES) are swapped aws -> azure, the only
lines that may differ are the cloud-specific ones pinned below (how the dev
rehearsal authenticates to its state backend). Any other "aws" stays as is, so
a copy that wrongly says "azure" where both should say "aws" is caught.

A failure here means one copy was edited without the other. Make the same
change in both. If the change really is cloud-specific, add the new lines to
CLOUD_SPECIFIC for that file.
"""

from __future__ import annotations

import difflib
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _sample_paths(root: Path) -> list[str]:
    return sorted(
        str(p.relative_to(root))
        for p in (*root.glob(".github/workflows/*.yml"), *root.glob(".github/workflows/*.yaml"),
                  *root.glob("azure-pipelines/*.yml"), *root.glob("azure-pipelines/*.yaml"))
    )


SAMPLES = sorted(
    _sample_paths(ROOT / "aws")
)

# Lines allowed to differ, per sample. "aws" lists the aws copy's lines as
# shipped (before the cloud-name swap); "azure" lists the azure copy's lines.
CLOUD_SPECIFIC: dict[str, dict[str, set[str]]] = {
    ".github/workflows/dev-rehearse.yml": {
        "aws": {
            "# The \"dev\" environment's variables (the dev deployer and dev state role):",
            "#   DEV_DEPLOYER_CLIENT_ID  DEV_STATE_ROLE_ARN  DEV_STATE_REGION",
            "          role-to-assume: ${{ vars.DEV_STATE_ROLE_ARN }}",
            "          aws-region: ${{ vars.DEV_STATE_REGION }}",
        },
        "azure": {
            "# The \"dev\" environment's variables (the dev deployer and dev state identity):",
            "#   DEV_DEPLOYER_CLIENT_ID  DEV_STATE_CLIENT_ID  AZURE_TENANT_ID  AZURE_SUBSCRIPTION_ID",
            "      ARM_USE_OIDC: true",
            "      ARM_USE_AZUREAD: true",
            "      ARM_CLIENT_ID: ${{ vars.DEV_STATE_CLIENT_ID }}",
            "      ARM_TENANT_ID: ${{ vars.AZURE_TENANT_ID }}",
            "      ARM_SUBSCRIPTION_ID: ${{ vars.AZURE_SUBSCRIPTION_ID }}",
            "          client-id: ${{ vars.DEV_STATE_CLIENT_ID }}",
            "          tenant-id: ${{ vars.AZURE_TENANT_ID }}",
            "          subscription-id: ${{ vars.AZURE_SUBSCRIPTION_ID }}",
        },
    },
    "azure-pipelines/dev-rehearse.yml": {
        "aws": {
            "#   DEV_DATABRICKS_WORKSPACE_ID  DEV_DATABRICKS_WORKSPACE_HOST  DEV_STATE_REGION",
            "                # Configure service connection genierails-dev-state-aws with",
            "                # Azure DevOps workload identity federation to the state role.",
            "                - task: AWSShellScript@1",
            "                    awsCredentials: genierails-dev-state-aws",
            "                    regionName: $(DEV_STATE_REGION)",
            "                    scriptType: inline",
            "                    # GenieRails never creates a missing GENIERAILS_STATE_DIR; this throwaway one is made here.",
            "                    inlineScript: mkdir -p -m 700 \"$GENIERAILS_STATE_DIR\" && make rehearse ENV=dev",
        },
        "azure": {
            "#   DEV_DATABRICKS_WORKSPACE_ID  DEV_DATABRICKS_WORKSPACE_HOST  AZURE_SUBSCRIPTION_ID",
            "                # The service connection must use workload identity federation.",
            "                - task: AzureCLI@2",
            "                    azureSubscription: genierails-dev-state-azure",
            "                    addSpnToEnvironment: true",
            "                    scriptType: bash",
            "                    scriptLocation: inlineScript",
            "                    inlineScript: |",
            "                      export ARM_OIDC_TOKEN=\"$idToken\"",
            "                      export ARM_CLIENT_ID=\"$servicePrincipalId\"",
            "                      export ARM_TENANT_ID=\"$tenantId\"",
            "                      # GenieRails never creates a missing GENIERAILS_STATE_DIR; this throwaway one is made here.",
            "                      mkdir -p -m 700 \"$GENIERAILS_STATE_DIR\"",
            "                      make rehearse ENV=dev",
            "                    ARM_USE_OIDC: true",
            "                    ARM_USE_AZUREAD: true",
            "                    ARM_SUBSCRIPTION_ID: $(AZURE_SUBSCRIPTION_ID)",
        },
    },
}

CLOUD_SPECIFIC_PATTERNS: dict[str, dict[str, tuple[re.Pattern[str], ...]]] = {
    ".github/workflows/dev-rehearse.yml": {
        "aws": (
            re.compile(r"^\s+- uses: aws-actions/configure-aws-credentials@[0-9a-f]{40} # v\d+(\.\d+)*$"),
        ),
        "azure": (
            re.compile(r"^\s+- uses: azure/login@[0-9a-f]{40} # v\d+(\.\d+)*$"),
        ),
    },
}


# The places a sample names its own cloud. "{cloud}" is the cloud name; only
# these exact sites are swapped aws -> azure before diffing.
CLOUD_NAME_SITES = (
    "({cloud})",                          # workflow / pipeline display names
    "working-directory: {cloud}",         # GitHub defaults.run
    "workingDirectory: {cloud}",          # Azure DevOps steps
    "'{cloud}/**'",                       # GitHub paths filter
    "include: [{cloud}, shared]",         # Azure DevOps paths filter
    "changes {cloud}/ or shared/",        # obsolete-run comment and error text
    "genierails-dev-{cloud}",             # Azure DevOps dev pipeline name
    "genierails-dev-receipt-{cloud}-",    # receipt artifact name
    "genierails-prod-maintain-{cloud}",   # GitHub concurrency group
    "genierails-state/{cloud}/",          # receipt path under the state dir
)


def _site_pattern(site: str, cloud: str) -> re.Pattern[str]:
    before, after = (re.escape(part) for part in site.split("{cloud}"))
    # A site ending in the cloud name must not match a longer token (aws-x, awsx).
    tail = "" if after else r"(?![\w-])"
    return re.compile(before + re.escape(cloud) + after + tail)


def _to_azure(text: str) -> str:
    for site in CLOUD_NAME_SITES:
        text = _site_pattern(site, "aws").sub(lambda _m, s=site: s.replace("{cloud}", "azure"), text)
    return text


def _differing_lines(aws_text: str, azure_text: str) -> tuple[list[str], list[str]]:
    """Lines of each copy outside the blocks the two copies share."""
    aws_lines, azure_lines = _to_azure(aws_text).splitlines(), azure_text.splitlines()
    only_aws: list[str] = []
    only_azure: list[str] = []
    matcher = difflib.SequenceMatcher(None, aws_lines, azure_lines, autojunk=False)
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag != "equal":
            only_aws += aws_lines[i1:i2]
            only_azure += azure_lines[j1:j2]
    return only_aws, only_azure


def test_every_sample_ships_for_both_clouds():
    azure = _sample_paths(ROOT / "azure")
    assert SAMPLES and SAMPLES == azure
    assert set(CLOUD_SPECIFIC) <= set(SAMPLES)
    assert set(CLOUD_SPECIFIC_PATTERNS) <= set(SAMPLES)


@pytest.mark.parametrize("sample", SAMPLES)
def test_cloud_copies_differ_only_in_cloud_specific_lines(sample):
    only_aws, only_azure = _differing_lines((ROOT / "aws" / sample).read_text(), (ROOT / "azure" / sample).read_text())
    allowed = CLOUD_SPECIFIC.get(sample, {"aws": set(), "azure": set()})
    patterns = CLOUD_SPECIFIC_PATTERNS.get(sample, {"aws": (), "azure": ()})
    drifted_aws = [
        line for line in only_aws
        if line not in {_to_azure(a) for a in allowed["aws"]}
        and not any(p.fullmatch(line) for p in patterns["aws"])
    ]
    drifted_azure = [
        line for line in only_azure
        if line not in allowed["azure"]
        and not any(p.fullmatch(line) for p in patterns["azure"])
    ]
    assert not drifted_aws and not drifted_azure, (
        f"aws/{sample} and azure/{sample} have drifted. Make the same change in both copies "
        f"(or pin genuinely cloud-specific lines in CLOUD_SPECIFIC).\n"
        f"only in aws (after aws->azure): {drifted_aws}\nonly in azure: {drifted_azure}"
    )


@pytest.mark.parametrize("sample", sorted(set(CLOUD_SPECIFIC) | set(CLOUD_SPECIFIC_PATTERNS)))
def test_pinned_cloud_specific_lines_still_exist(sample):
    """A stale pin would let that line drift unnoticed later, so each one must still differ."""
    only_aws, only_azure = _differing_lines((ROOT / "aws" / sample).read_text(), (ROOT / "azure" / sample).read_text())
    allowed = CLOUD_SPECIFIC.get(sample, {"aws": set(), "azure": set()})
    assert {_to_azure(a) for a in allowed["aws"]} <= set(only_aws)
    assert allowed["azure"] <= set(only_azure)
    patterns = CLOUD_SPECIFIC_PATTERNS.get(sample, {"aws": (), "azure": ()})
    for pattern in patterns["aws"]:
        assert sum(1 for line in only_aws if pattern.fullmatch(line)) == 1
    for pattern in patterns["azure"]:
        assert sum(1 for line in only_azure if pattern.fullmatch(line)) == 1


@pytest.mark.parametrize("site", CLOUD_NAME_SITES)
def test_every_cloud_name_site_still_occurs_in_both_clouds(site):
    """A stale site would let a future, unrelated match be swapped silently."""
    aws_hits = sum(len(_site_pattern(site, "aws").findall((ROOT / "aws" / s).read_text())) for s in SAMPLES)
    azure_hits = sum(len(_site_pattern(site, "azure").findall((ROOT / "azure" / s).read_text())) for s in SAMPLES)
    assert aws_hits and aws_hits == azure_hits, (site, aws_hits, azure_hits)


def test_only_allowlisted_cloud_names_are_swapped():
    assert _differing_lines("use aws CLI\n", "use azure CLI\n") == (["use aws CLI"], ["use azure CLI"])
    assert _differing_lines("aws-region: x\n", "azure-region: x\n") == (["aws-region: x"], ["azure-region: x"])
    assert _differing_lines("workingDirectory: aws-x\n", "workingDirectory: azure-x\n")[0] == ["workingDirectory: aws-x"]
    aws = ("name: GenieRails dev (aws)\n    working-directory: aws\n      - 'aws/**'\n"
           "  group: genierails-prod-maintain-aws\n  path: genierails-state/aws/dev/\n")
    assert _differing_lines(aws, aws.replace("aws", "azure")) == ([], [])


def test_drift_in_a_shared_line_is_caught():
    aws = "name: x (aws)\nsteps:\n  - run: make check ENV=dev\n"
    assert _differing_lines(aws, "name: x (azure)\nsteps:\n  - run: make check ENV=dev\n") == ([], [])
    assert _differing_lines(aws, "name: x (azure)\nsteps:\n  - run: make check ENV=prod\n") == (
        ["  - run: make check ENV=dev"], ["  - run: make check ENV=prod"])
