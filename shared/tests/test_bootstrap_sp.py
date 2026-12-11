import os
import re
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest
import requests
from databricks.sdk.config import Config as SdkConfig
from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated
from databricks.sdk.errors.parser import _Parser
from databricks.sdk.service.catalog import (
    CatalogInfo,
    MetastoreAssignment,
    MetastoreInfo,
    Privilege,
)
from databricks.sdk.service.iam import ComplexValue, User, WorkspacePermission

from scripts.bootstrap_sp import (
    Config,
    _clients,
    _config_from_args,
    _is_auth_error,
    _is_not_found,
    _plan,
    _preflight_target_catalog,
    _workspace_host,
    bootstrap,
    main,
    parser,
)
from scripts.auth_tfvars import copy_auth_tfvars, ensure_template
from model_defaults import DEFAULT_MODELS


ROOT = Path(__file__).parents[2]
SHARED_ROOT = ROOT / "shared"


def test_model_endpoint_defaults_stay_synchronized():
    assert (
        Config.__dataclass_fields__["model_endpoint"].default
        == DEFAULT_MODELS["databricks"]
    )
    makefile = (SHARED_ROOT / "Makefile.shared").read_text()
    match = re.search(r"^MODEL_ENDPOINT \?= (\S+)$", makefile, re.M)
    assert match and match.group(1) == DEFAULT_MODELS["databricks"]


@pytest.mark.parametrize("make", ["/usr/bin/make", "/opt/homebrew/bin/gmake"])
@pytest.mark.parametrize("via_environment", [False, True], ids=["make-var", "shell-env"])
def test_generate_make_variable_reaches_recipe_without_export_prerequisite(
    tmp_path, make, via_environment
):
    make_path = Path(make)
    if not make_path.exists():
        pytest.skip(f"{make} is not installed")
    wrapper = tmp_path / "Makefile"
    wrapper.write_text(
        f"SHARED_ROOT := {SHARED_ROOT}\n"
        f"CLOUD_ROOT := {tmp_path / 'cloud'}\n"
        "CLOUD := aws\n"
        f"include {SHARED_ROOT / 'Makefile.shared'}\n"
        "generate: ; @printf 'MODEL_ENDPOINT=%s\\n' \"$$MODEL_ENDPOINT\"\n"
    )
    env = os.environ.copy()
    if via_environment:
        env["MODEL_ENDPOINT"] = "review-model"
    else:
        env.pop("MODEL_ENDPOINT", None)
    command = [
        str(make_path), "--no-print-directory", "-f", str(wrapper),
        "-o", "_guarded-bootstrap", "-o", "_guard-workspace-target", "generate",
    ]
    if not via_environment:
        command.append("MODEL_ENDPOINT=review-model")
    result = subprocess.run(
        command,
        text=True,
        capture_output=True,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "MODEL_ENDPOINT=review-model"


def _fake(*, existing=False, existing_secrets=True, roles=()):
    account = MagicMock()
    sp = SimpleNamespace(
        id="42",
        application_id="client-123",
        display_name="deploy",
        roles=[SimpleNamespace(value=role) for role in roles],
    )
    account.service_principals.list.return_value = [sp] if existing else []
    account.service_principals.create.return_value = sp
    account.service_principal_secrets.list.return_value = (
        [SimpleNamespace(id="existing-secret")] if existing_secrets else []
    )
    account.service_principal_secrets.create.return_value = SimpleNamespace(
        secret="super-secret", id="secret-id", expire_time="2099-01-01T00:00:00Z"
    )
    account.access_control.get_rule_set.return_value = SimpleNamespace(
        etag="etag-1", grant_rules=[]
    )
    account.workspaces.get.return_value = SimpleNamespace(workspace_url="dbc.example.com")
    workspace = MagicMock()
    workspace.metastores.current.return_value = MetastoreAssignment(
        workspace_id=123, metastore_id="meta-1"
    )
    workspace.metastores.get.return_value = MetastoreInfo(
        metastore_id="meta-1", owner="caller@example.com"
    )
    workspace.catalogs.get.return_value = CatalogInfo(owner="caller@example.com")
    workspace.current_user.me.return_value = User(
        user_name="caller@example.com", display_name="Caller",
        groups=[ComplexValue(display="admins")],
    )
    workspace.grants.get_effective.return_value = SimpleNamespace(privilege_assignments=[])
    workspace.api_client.do.return_value = {"id": "abcdef1234567890"}
    workspace_factory = MagicMock(return_value=workspace)
    return account, workspace, workspace_factory, lambda _cfg: (account, workspace_factory)


def _cfg(**overrides):
    values = dict(
        account_id="acct",
        workspace_ids=(123,),
        sp_name="deploy",
        yes=True,
        model_endpoint="custom-model",
    )
    values.update(overrides)
    return Config(**values)


def _preflight(workspace):
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(workspace_url="dbc.example.com")
    workspace_factory = MagicMock(return_value=workspace)
    _preflight_target_catalog(
        _cfg(target_catalog="existing_catalog"), account, workspace_factory
    )


def _not_metastore_owner(workspace):
    workspace.metastores.get.return_value = MetastoreInfo(
        metastore_id="meta-1", owner="metastore-owner@example.com"
    )


def test_workspace_client_derives_azure_host_from_deployment_name():
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(
        deployment_name="adb-7405605806702166.6",
        cloud="azure",
    )
    host = _workspace_host(account, 7405605806702166)

    assert host == "https://adb-7405605806702166.6.azuredatabricks.net"


def test_workspace_client_derives_aws_host_from_deployment_name():
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(
        deployment_name="dbc-b89659bd-e807",
        cloud="aws",
    )
    host = _workspace_host(account, 123)

    assert host == "https://dbc-b89659bd-e807.cloud.databricks.com"


def test_workspace_client_treats_missing_cloud_as_aws():
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(
        deployment_name="dbc-b89659bd-e807",
    )
    host = _workspace_host(account, 123)

    assert host == "https://dbc-b89659bd-e807.cloud.databricks.com"


def test_workspace_client_preserves_aws_deployment_domain():
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(
        deployment_name="dbc-b89659bd-e807.cloud.databricks.com",
        cloud="aws",
    )
    host = _workspace_host(account, 123)

    assert host == "https://dbc-b89659bd-e807.cloud.databricks.com"


def test_workspace_client_falls_back_to_dbc_workspace_id():
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace()
    host = _workspace_host(account, 456)

    assert host == "https://dbc-456.cloud.databricks.com"


def test_workspace_client_uses_azure_account_host_when_cloud_is_missing():
    account = MagicMock()
    account.config.host = "https://accounts.azuredatabricks.net"
    account.workspaces.get.return_value = SimpleNamespace(
        deployment_name="adb-7405605806702166.6",
    )
    assert _workspace_host(account, 7405605806702166) == (
        "https://adb-7405605806702166.6.azuredatabricks.net"
    )


def test_workspace_client_never_guesses_aws_host_for_azure_account():
    account = MagicMock()
    account.config.host = "https://accounts.azuredatabricks.net"
    account.workspaces.get.return_value = SimpleNamespace()
    with pytest.raises(ValueError, match="Workspace API returns one of those fields"):
        _workspace_host(account, 456)


@pytest.mark.parametrize("account_host, suffix", [
    ("https://accounts.azuredatabricks.us", "azuredatabricks.us"),
    ("https://accounts.databricks.azure.cn", "databricks.azure.cn"),
])
def test_workspace_client_derives_sovereign_azure_domain(account_host, suffix):
    account = MagicMock()
    account.config.host = account_host
    account.workspaces.get.return_value = SimpleNamespace(deployment_name="adb-123.4")
    assert _workspace_host(account, 123) == f"https://adb-123.4.{suffix}"


@pytest.mark.parametrize("full_host", [
    "adb-123.4.azuredatabricks.us",
    "adb-123.4.databricks.azure.cn",
])
def test_workspace_client_preserves_sovereign_azure_deployment_domain(full_host):
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(deployment_name=full_host)
    assert _workspace_host(account, 123) == f"https://{full_host}"


def test_preflight_catalog_owner_passes_without_effective_grant_lookup():
    _account, workspace, _workspace_factory, _factory = _fake()

    _preflight(workspace)

    workspace.grants.get_effective.assert_not_called()


def test_preflight_metastore_owner_passes():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(owner="someone-else@example.com")
    workspace.metastores.current.return_value = MetastoreAssignment(
        workspace_id=123, metastore_id="meta-1"
    )
    workspace.metastores.get.return_value = MetastoreInfo(
        metastore_id="meta-1", owner="caller@example.com"
    )

    _preflight(workspace)

    workspace.grants.get_effective.assert_not_called()
    workspace.metastores.get.assert_called_once_with("meta-1")


def test_preflight_workspace_admin_owns_this_workspaces_default_catalog():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_existing_catalog_123"
    )
    workspace.current_user.me.return_value = User(
        user_name="caller@example.com",
        groups=[ComplexValue(display="admins")],
    )

    _preflight(workspace)

    workspace.grants.get_effective.assert_not_called()


def test_preflight_workspace_admin_owner_name_can_differ_from_catalog_name():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_original_workspace_name_123"
    )
    workspace.current_user.me.return_value = User(
        user_name="caller@example.com",
        groups=[ComplexValue(display="admins")],
    )

    _preflight(workspace)

    workspace.grants.get_effective.assert_not_called()


def test_preflight_workspace_admin_owner_requires_admins_group_membership():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_existing_catalog_123"
    )
    workspace.current_user.me.return_value = User(
        user_name="caller@example.com", groups=[]
    )
    _not_metastore_owner(workspace)

    with pytest.raises(RuntimeError, match="caller 'caller@example.com'.*catalog owner"):
        _preflight(workspace)


def test_preflight_display_name_admins_does_not_grant_workspace_admin_authority():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_existing_catalog_123"
    )
    workspace.current_user.me.return_value = User(
        user_name="caller@example.com", display_name="Admins", groups=[]
    )
    _not_metastore_owner(workspace)

    with pytest.raises(RuntimeError, match="caller 'caller@example.com'.*catalog owner"):
        _preflight(workspace)


def test_preflight_workspace_admin_group_for_another_workspace_does_not_own_catalog():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_existing_catalog_456"
    )
    workspace.current_user.me.return_value = User(
        user_name="caller@example.com",
        groups=[ComplexValue(display="admins")],
    )
    _not_metastore_owner(workspace)

    with pytest.raises(RuntimeError, match="caller 'caller@example.com'.*catalog owner"):
        _preflight(workspace)


def test_preflight_metastore_get_permission_error_falls_through_to_manage():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(owner="someone-else@example.com")
    workspace.metastores.get.side_effect = PermissionDenied("cannot read metastore")

    with pytest.raises(
        RuntimeError,
        match=r"metastore owner is '<unavailable>'.*lacks effective MANAGE",
    ):
        _preflight(workspace)

    workspace.grants.get_effective.assert_called_once()


def test_preflight_metastore_get_non_permission_error_is_not_swallowed():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.metastores.get.side_effect = RuntimeError("metastore lookup failed")

    with pytest.raises(RuntimeError, match="Cause: RuntimeError: metastore lookup failed"):
        _preflight(workspace)


def test_preflight_missing_metastore_id_skips_metastore_lookup():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = CatalogInfo(owner="someone-else@example.com")
    workspace.metastores.current.return_value = MetastoreAssignment(
        workspace_id=123, metastore_id=None
    )

    with pytest.raises(RuntimeError, match=r"no metastore is assigned"):
        _preflight(workspace)

    workspace.metastores.get.assert_not_called()


def test_preflight_non_owner_with_effective_manage_passes():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = SimpleNamespace(owner="someone-else@example.com")
    _not_metastore_owner(workspace)
    workspace.grants.get_effective.return_value = SimpleNamespace(
        privilege_assignments=[SimpleNamespace(
            privileges=[SimpleNamespace(privilege="MANAGE")]
        )]
    )

    _preflight(workspace)

    workspace.grants.get_effective.assert_called_once_with(
        securable_type="catalog",
        full_name="existing_catalog",
        principal="caller@example.com",
    )


def test_preflight_non_owner_without_manage_fails():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = SimpleNamespace(owner="someone-else@example.com")
    _not_metastore_owner(workspace)

    with pytest.raises(RuntimeError, match="preflight failed.*catalog owner"):
        _preflight(workspace)


def test_preflight_owner_ignores_effective_grant_lookup_failure():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.grants.get_effective.side_effect = RuntimeError("unavailable")

    _preflight(workspace)

    workspace.grants.get_effective.assert_not_called()


def test_preflight_owner_match_is_case_insensitive():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = SimpleNamespace(owner="CALLER@EXAMPLE.COM")

    _preflight(workspace)

    workspace.grants.get_effective.assert_not_called()


def test_dry_run_runs_read_only_preflight_and_makes_no_writes():
    account, workspace, workspace_factory, factory = _fake()
    output = []
    assert bootstrap(_cfg(dry_run=True), client_factory=factory, emit=output.append) == 0
    workspace_factory.assert_called_once_with("https://dbc.example.com")
    workspace.api_client.do.assert_called_once_with(
        "GET", "/api/2.0/serving-endpoints/custom-model"
    )
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    workspace.grants.update.assert_not_called()
    assert any("model access path CAN_QUERY on custom-model" in line for line in output)
    assert output[-1] == "DRY RUN: read-only preflight passed; no changes were made."


def test_declining_confirmation_makes_no_client_calls():
    factory = MagicMock()
    output = []
    assert bootstrap(
        _cfg(yes=False), client_factory=factory, emit=output.append, ask=lambda _prompt: "no"
    ) == 1
    factory.assert_not_called()
    assert output[-1] == "Aborted; no changes were made."


def test_target_catalog_flows_from_parser_to_config():
    args = parser().parse_args([
        "--account-id", "acct",
        "--workspace-id", "123,456",
        "--target-catalog", "existing_catalog",
    ])

    cfg = _config_from_args(args)

    assert cfg.workspace_ids == (123, 456)
    assert cfg.target_catalogs == ("existing_catalog", "existing_catalog")


def test_per_workspace_catalogs_align_with_workspace_ids():
    args = parser().parse_args([
        "--account-id", "acct", "--workspace-id", "123,456",
        "--target-catalog", "dev_cat,prod_cat",
    ])
    cfg = _config_from_args(args)
    assert cfg.target_catalogs == ("dev_cat", "prod_cat")
    output = []
    _plan(cfg, output.append)
    assert any("workspace 123" in line and "dev_cat" in line for line in output)
    assert any("workspace 456" in line and "prod_cat" in line for line in output)


def test_bad_target_catalog_count_exits_cleanly(capsys):
    result = main([
        "--account-id", "acct", "--workspace-id", "123,456,789",
        "--target-catalog", "dev_cat,prod_cat", "--dry-run",
    ])
    assert result == 2
    assert "2 catalog(s) for 3 workspace ID(s)" in capsys.readouterr().err


def test_empty_target_catalog_item_exits_cleanly(capsys):
    result = main([
        "--account-id", "acct", "--workspace-id", "123,456",
        "--target-catalog", "dev_cat,,prod_cat", "--dry-run",
    ])
    assert result == 2
    assert "contains an empty catalog name" in capsys.readouterr().err


def test_dry_run_falls_back_offline_only_when_credentials_are_absent():
    output = []
    factory = MagicMock(side_effect=ValueError(
        "default auth: cannot configure default credentials"
    ))
    assert bootstrap(_cfg(dry_run=True), client_factory=factory, emit=output.append) == 0
    assert output[-1].startswith("DRY RUN OFFLINE: credentials are absent")


def test_workspace_profile_flows_from_parser_to_config():
    args = parser().parse_args([
        "--account-id", "acct", "--workspace-id", "123,456",
        "--workspace-profile", "dev,prod",
    ])
    cfg = _config_from_args(args)
    assert cfg.workspace_profiles == ("dev", "prod")


def test_multiple_workspaces_require_one_profile_each():
    args = parser().parse_args([
        "--account-id", "acct", "--workspace-id", "123,456",
        "--workspace-profile", "dev",
    ])
    with pytest.raises(ValueError, match=r"1 profile\(s\).*2 workspace ID\(s\)"):
        _config_from_args(args)


def test_bad_workspace_profile_count_exits_cleanly(capsys):
    result = main([
        "--account-id", "acct",
        "--workspace-id", "123",
        "--workspace-profile", "dev,prod",
    ])

    assert result == 2
    assert (
        "ERROR: --workspace-profile supplied 2 profile(s) for 1 workspace ID(s); "
        "supply exactly one profile per workspace"
    ) in capsys.readouterr().err


def test_clients_reuses_m2m_credentials_for_workspace():
    sdk_config = SimpleNamespace(
        auth_type="oauth-m2m", client_id="client-id", client_secret="client-secret"
    )
    with patch("databricks.sdk.AccountClient"), \
         patch("databricks.sdk.WorkspaceClient") as workspace_client, \
         patch("databricks.sdk.config.Config", return_value=sdk_config):
        _account, factory = _clients(_cfg(profile="account"))
        factory("https://dbc.example.com")
    workspace_client.assert_called_once_with(
        host="https://dbc.example.com",
        client_id="client-id",
        client_secret="client-secret",
    )


def test_clients_reuses_azure_sp_profile_with_workspace_host():
    sdk_config = SimpleNamespace(
        auth_type="azure-client-secret",
        azure_client_id="azure-client",
        azure_client_secret="azure-secret",
        azure_tenant_id="azure-tenant",
        azure_environment="PUBLIC",
        azure_workspace_resource_id="/subscriptions/account-profile/workspaces/wrong",
    )
    with patch("databricks.sdk.AccountClient"), \
         patch("databricks.sdk.WorkspaceClient") as workspace_client, \
         patch("databricks.sdk.config.Config", return_value=sdk_config):
        _account, factory = _clients(_cfg(profile="azure-account-sp"))
        factory("https://adb-123.4.azuredatabricks.net")
    workspace_client.assert_called_once_with(
        host="https://adb-123.4.azuredatabricks.net",
        azure_client_id="azure-client",
        azure_client_secret="azure-secret",
        azure_tenant_id="azure-tenant",
        azure_environment="PUBLIC",
    )
    assert "azure_workspace_resource_id" not in workspace_client.call_args.kwargs


def test_m2m_builds_fresh_workspace_auth_without_mutating_account_config():
    account_host = "https://accounts.cloud.databricks.com"
    workspace_host = "https://dbc.example.com"
    discovered_urls = []

    def oidc_response(_client, _method, url, **_kwargs):
        discovered_urls.append(url)
        token_host = workspace_host if url.startswith(workspace_host) else account_host
        # databricks-sdk >= 0.148 first reads the host metadata and takes the
        # OIDC discovery URL from it; answer as real hosts do (older SDKs
        # never ask).
        if url.endswith("/.well-known/databricks-config"):
            oidc = "/oidc" if token_host == workspace_host else "/oidc/accounts/{account_id}"
            return {"oidc_endpoint": f"{token_host}{oidc}"}
        return {
            "authorization_endpoint": f"{token_host}/oidc/v1/authorize",
            "token_endpoint": f"{token_host}/oidc/v1/token",
        }

    token_response = MagicMock(ok=True)
    token_response.json.return_value = {
        "access_token": "workspace-token",
        "token_type": "Bearer",
        "expires_in": 3600,
    }
    with patch("databricks.sdk.oauth._BaseClient.do", autospec=True,
               side_effect=oidc_response), \
         patch("databricks.sdk.oauth.requests.post", return_value=token_response) as post:
        account_config = SdkConfig(
            host=account_host,
            account_id="acct",
            client_id="client-id",
            client_secret="client-secret",
            auth_type="oauth-m2m",
        )
        account_header_factory = account_config._header_factory

        with patch("databricks.sdk.AccountClient"), \
             patch("databricks.sdk.config.Config", return_value=account_config):
            _account, factory = _clients(_cfg(profile="account-m2m"))
            workspace = factory(workspace_host)
        headers = workspace.config.authenticate()

    assert headers["Authorization"] == "Bearer workspace-token"
    assert workspace.config._header_factory is not account_header_factory
    assert account_config.host == account_host
    assert account_config.account_id == "acct"
    assert f"{workspace_host}/oidc/.well-known/oauth-authorization-server" in discovered_urls
    assert post.call_args.args[0] == f"{workspace_host}/oidc/v1/token"


@pytest.mark.parametrize("account_auth_type", ["databricks-cli", "pat", "external-browser"])
def test_clients_uses_host_based_cli_auth_for_non_reusable_account_auth(account_auth_type):
    sdk_config = SimpleNamespace(
        host="https://accounts.cloud.databricks.com", auth_type=account_auth_type
    )
    with patch("databricks.sdk.AccountClient"), \
         patch("databricks.sdk.WorkspaceClient") as workspace_client, \
         patch("databricks.sdk.config.Config", return_value=sdk_config):
        _account, factory = _clients(_cfg(profile="account"))
        factory("https://dbc.example.com")
    workspace_client.assert_called_once_with(
        host="https://dbc.example.com", auth_type="databricks-cli"
    )


def test_clients_rejects_workspace_profile_for_another_host():
    configs = {
        "account": SimpleNamespace(auth_type="databricks-cli"),
        "wrong": SimpleNamespace(host="https://other.example.com"),
    }
    with patch("databricks.sdk.AccountClient"), \
         patch("databricks.sdk.WorkspaceClient"), \
         patch("databricks.sdk.config.Config", side_effect=lambda profile: configs[profile]):
        _account, factory = _clients(
            _cfg(profile="account", workspace_profiles=("wrong",))
        )
        with pytest.raises(RuntimeError, match="not 'https://dbc.example.com'"):
            factory("https://dbc.example.com")


def test_plan_distinguishes_greenfield_and_brownfield_grants():
    greenfield_output = []
    brownfield_output = []

    _plan(_cfg(), greenfield_output.append)
    _plan(_cfg(target_catalog="existing_catalog"), brownfield_output.append)

    assert any("CREATE_CATALOG on its metastore" in line for line in greenfield_output)
    assert not any("MANAGE + APPLY_TAG on catalog" in line for line in greenfield_output)
    assert any(
        "USE_CATALOG + USE_SCHEMA + SELECT + MANAGE + APPLY_TAG on catalog existing_catalog" in line
        for line in brownfield_output
    )
    assert not any("CREATE_CATALOG on its metastore" in line for line in brownfield_output)


def test_apply_uses_exact_scoped_grants():
    account, workspace, workspace_factory, factory = _fake()
    output = []
    assert bootstrap(_cfg(), client_factory=factory, emit=output.append) == 0

    account.service_principals.create.assert_called_once_with(display_name="deploy", active=True)
    account.service_principal_secrets.create.assert_called_once_with(service_principal_id=42)
    account.api_client.do.assert_called_once_with(
        "PATCH",
        "/api/2.0/accounts/acct/scim/v2/ServicePrincipals/42",
        body={
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": "roles",
                "value": [{"value": "account_admin"}],
            }],
        },
    )
    account.workspace_assignment.update.assert_called_once_with(
        workspace_id=123,
        principal_id=42,
        permissions=[WorkspacePermission.ADMIN],
    )
    workspace_factory.assert_called_once_with("https://dbc.example.com")

    metastore_call = workspace.grants.update.call_args.kwargs
    assert metastore_call["securable_type"] == "metastore"
    assert metastore_call["full_name"] == "meta-1"
    assert len(metastore_call["changes"]) == 1
    assert metastore_call["changes"][0].principal == "client-123"
    assert metastore_call["changes"][0].add == [Privilege.CREATE_CATALOG]
    assert Privilege.ALL_PRIVILEGES not in metastore_call["changes"][0].add
    assert all(
        call.kwargs["securable_type"] != "catalog"
        for call in workspace.grants.update.call_args_list
    )

    assert workspace.api_client.do.call_args_list == [
        call(
            "GET",
            "/api/2.0/serving-endpoints/custom-model",
        ),
        call(
            "PATCH",
            "/api/2.0/permissions/serving-endpoints/abcdef1234567890",
            body={"access_control_list": [{
                "service_principal_name": "client-123", "permission_level": "CAN_QUERY"
            }]},
        ),
    ]
    assert "GRANTED workspace 123: CAN_QUERY on custom-model" in output


def _fmapi_endpoint():
    return {
        "endpoint_type": "FOUNDATION_MODEL_API",
        "config": {"served_entities": [{
            "foundation_model": {"name": "system.ai.databricks-claude-sonnet-4-6"}
        }]},
    }


@pytest.mark.parametrize("execute_source", ["account users", "reused sp"])
def test_fmapi_with_inherited_execute_is_unchanged_without_permissions_patch(
    execute_source,
):
    _account, workspace, _workspace_factory, factory = _fake(existing=True)
    workspace.api_client.do.return_value = _fmapi_endpoint()
    workspace.metastores.get.return_value = MetastoreInfo(
        metastore_id="meta-1", owner="joseph@example.com"
    )
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_louis_serverless_123"
    )
    workspace.functions.get.return_value = SimpleNamespace(owner="System user")

    def effective(*, principal, **_kwargs):
        if principal == "account users" and execute_source == "account users":
            raise PermissionDenied(
                "User does not have READ METADATA on Routine or Model"
            )
        if principal == "caller@example.com" and execute_source == "account users":
            # Exact shape observed from Azure: querying the caller succeeds and
            # identifies the inherited account-users assignment and its ancestor.
            return {
                "privilege_assignments": [{
                    "principal": "account users",
                    "privileges": [{
                        "inherited_from_name": "system.ai",
                        "inherited_from_type": "SCHEMA",
                        "privilege": "EXECUTE",
                    }],
                }],
            }
        if principal == "client-123" and execute_source == "reused sp":
            return SimpleNamespace(privilege_assignments=[SimpleNamespace(
                principal="client-123",
                privileges=[SimpleNamespace(privilege=Privilege.EXECUTE)],
            )])
        return SimpleNamespace(privilege_assignments=[])

    workspace.grants.get_effective.side_effect = effective
    dry_output = []
    assert bootstrap(
        _cfg(model_endpoint="databricks-claude-sonnet-4-6", dry_run=True,
             target_catalog="existing_catalog"),
        client_factory=factory,
        emit=dry_output.append,
    ) == 0
    output = []

    bootstrap(_cfg(model_endpoint="databricks-claude-sonnet-4-6",
                   target_catalog="existing_catalog"),
              client_factory=factory, emit=output.append)

    assert any(
        "model access UNCHANGED via UC EXECUTE (inherited)" in line
        for line in dry_output
    )
    function_updates = [item for item in workspace.grants.update.call_args_list
                        if item.kwargs["securable_type"] == "function"]
    assert function_updates == []
    assert any(line.startswith("UNCHANGED workspace 123: EXECUTE on system.ai.")
               for line in output)


def _fmapi_without_caller_authority(workspace):
    workspace.api_client.do.return_value = _fmapi_endpoint()
    workspace.metastores.get.return_value = MetastoreInfo(
        metastore_id="meta-1", owner="joseph@example.com"
    )
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_louis_serverless_123"
    )
    workspace.functions.get.return_value = SimpleNamespace(owner="System user")


def test_fmapi_execute_held_directly_by_caller_is_not_account_users_access():
    """Only an assignment naming `account users` proves the new SP inherits EXECUTE."""
    _account, workspace, _workspace_factory, factory = _fake()
    _fmapi_without_caller_authority(workspace)

    def effective(*, principal, **_kwargs):
        if principal == "account users":
            raise PermissionDenied("User does not have READ METADATA on Routine or Model")
        if principal == "caller@example.com":
            return {"privilege_assignments": [{
                "principal": "caller@example.com",
                "privileges": [{"privilege": "EXECUTE"}],
            }]}
        return SimpleNamespace(privilege_assignments=[])

    workspace.grants.get_effective.side_effect = effective
    with pytest.raises(RuntimeError, match="lacks effective MANAGE"):
        bootstrap(
            _cfg(model_endpoint="databricks-claude-sonnet-4-6", dry_run=True,
                 target_catalog="existing_catalog"),
            client_factory=factory,
            emit=MagicMock(),
        )


@pytest.mark.parametrize("failing", ["account users", "caller@example.com"])
def test_fmapi_non_permission_effective_lookup_failure_stops_preflight(failing):
    """Only PERMISSION_DENIED falls through to the next read-only check."""
    _account, workspace, _workspace_factory, factory = _fake()
    workspace.api_client.do.return_value = _fmapi_endpoint()

    def effective(*, principal, **_kwargs):
        if principal == "account users" and failing == "caller@example.com":
            raise PermissionDenied("User does not have READ METADATA on Routine or Model")
        if principal == failing:
            raise RuntimeError("upstream request timed out")
        return SimpleNamespace(privilege_assignments=[])

    workspace.grants.get_effective.side_effect = effective
    with pytest.raises(RuntimeError, match=r"preflight failed .*upstream request timed out"):
        bootstrap(
            _cfg(model_endpoint="databricks-claude-sonnet-4-6", dry_run=True,
                 target_catalog="existing_catalog"),
            client_factory=factory,
            emit=MagicMock(),
        )


def test_dry_run_states_model_access_once_per_workspace():
    _account, workspace, _workspace_factory, factory = _fake(existing=True)
    workspace.api_client.do.return_value = _fmapi_endpoint()
    workspace.grants.get_effective.return_value = {"privilege_assignments": [{
        "principal": "account users", "privileges": [{"privilege": "EXECUTE"}],
    }]}
    output = []
    assert bootstrap(
        _cfg(model_endpoint="databricks-claude-sonnet-4-6", dry_run=True,
             target_catalog="existing_catalog"),
        client_factory=factory, emit=output.append,
    ) == 0
    mentions = [line for line in output if "UC EXECUTE (inherited)" in line]
    assert mentions == [
        "PLAN RESOLVED workspace 123: model access UNCHANGED via UC EXECUTE (inherited) "
        "on databricks-claude-sonnet-4-6"
    ]


def test_fmapi_caller_effective_lookup_failure_is_actionable():
    _account, workspace, _workspace_factory, factory = _fake()
    workspace.api_client.do.return_value = _fmapi_endpoint()
    workspace.metastores.get.return_value = MetastoreInfo(
        metastore_id="meta-1", owner="joseph@example.com"
    )
    workspace.catalogs.get.return_value = CatalogInfo(
        owner="_workspace_admins_louis_serverless_123"
    )
    workspace.functions.get.return_value = SimpleNamespace(owner="System user")

    def effective(*, principal, **_kwargs):
        if principal == "caller@example.com":
            raise PermissionDenied("cannot inspect grants")
        return SimpleNamespace(privilege_assignments=[])

    workspace.grants.get_effective.side_effect = effective

    with pytest.raises(
        RuntimeError,
        match=(r"cannot prove MANAGE on function .*"
               r"Cause: PermissionDenied: cannot inspect grants"),
    ):
        bootstrap(
            _cfg(model_endpoint="databricks-claude-sonnet-4-6", dry_run=True,
                 target_catalog="existing_catalog"),
            client_factory=factory,
            emit=MagicMock(),
        )


def test_fmapi_without_execute_grants_execute_on_function():
    _account, workspace, _workspace_factory, factory = _fake()
    workspace.api_client.do.return_value = _fmapi_endpoint()

    bootstrap(_cfg(model_endpoint="databricks-claude-sonnet-4-6"),
              client_factory=factory, emit=MagicMock())

    function_call = workspace.grants.update.call_args_list[-1].kwargs
    assert function_call["securable_type"] == "function"
    assert function_call["full_name"] == "system.ai.databricks-claude-sonnet-4-6"
    assert function_call["changes"][0].principal == "client-123"
    assert function_call["changes"][0].add == [Privilege.EXECUTE]
    assert workspace.api_client.do.call_count == 1


def test_fmapi_grant_failure_names_endpoint_securable_workspace_and_host():
    _account, workspace, _workspace_factory, factory = _fake()
    workspace.api_client.do.return_value = _fmapi_endpoint()
    def fail_function_grant(*, securable_type, **_kwargs):
        if securable_type == "function":
            raise PermissionDenied("grant denied")

    workspace.grants.update.side_effect = fail_function_grant

    with pytest.raises(RuntimeError, match=(
        r"Foundation Model API endpoint 'databricks-claude-sonnet-4-6'.*"
        r"'system.ai.databricks-claude-sonnet-4-6'.*workspace 123 "
        r"\(https://dbc.example.com\).*metastore admin grant EXECUTE"
    )):
        bootstrap(_cfg(model_endpoint="databricks-claude-sonnet-4-6"),
                  client_factory=factory, emit=MagicMock())


def test_fmapi_rerun_is_unchanged_after_execute_grant():
    _account, workspace, _workspace_factory, factory = _fake(existing=True)
    workspace.api_client.do.return_value = _fmapi_endpoint()
    granted = False

    def effective(*, principal, **_kwargs):
        privileges = (
            [SimpleNamespace(privilege=Privilege.EXECUTE)]
            if principal == "client-123" and granted else []
        )
        return SimpleNamespace(privilege_assignments=[SimpleNamespace(
            privileges=privileges
        )])

    def update(*, securable_type, **_kwargs):
        nonlocal granted
        if securable_type == "function":
            granted = True

    workspace.grants.get_effective.side_effect = effective
    workspace.grants.update.side_effect = update

    bootstrap(_cfg(model_endpoint="databricks-claude-sonnet-4-6"),
              client_factory=factory, emit=MagicMock())
    output = []
    bootstrap(_cfg(model_endpoint="databricks-claude-sonnet-4-6"),
              client_factory=factory, emit=output.append)

    function_updates = [item for item in workspace.grants.update.call_args_list
                        if item.kwargs["securable_type"] == "function"]
    assert len(function_updates) == 1
    assert any(line.startswith("UNCHANGED workspace 123: EXECUTE") for line in output)


@pytest.mark.parametrize(
    ("lookup_result", "lookup_error", "expected"),
    [
        (None, NotFound("endpoint missing"), r"Cause: NotFound: endpoint missing"),
        ({}, None, r"endpoint lookup returned no ID"),
    ],
)
def test_serving_endpoint_lookup_failure_is_actionable(
    lookup_result, lookup_error, expected
):
    _account, workspace, _workspace_factory, factory = _fake()
    if lookup_error:
        workspace.api_client.do.side_effect = lookup_error
    else:
        workspace.api_client.do.return_value = lookup_result

    with pytest.raises(
        RuntimeError,
        match=(
            r"could not resolve serving endpoint 'custom-model' in workspace 123 "
            r"\(https://dbc.example.com\).*" + expected
        ),
    ):
        bootstrap(_cfg(), client_factory=factory, emit=MagicMock())


def test_apply_grants_exact_account_tag_policy_roles():
    account, _workspace, _workspace_factory, factory = _fake()
    bootstrap(_cfg(), client_factory=factory, emit=MagicMock())

    rule_name = "accounts/acct/ruleSets/default"
    account.access_control.get_rule_set.assert_called_once_with(name=rule_name, etag="")
    call = account.access_control.update_rule_set.call_args
    assert call.kwargs["name"] == rule_name
    update = call.kwargs["rule_set"]
    assert update.name == rule_name
    assert update.etag == "etag-1"
    assert [(rule.role, rule.principals) for rule in update.grant_rules] == [
        ("roles/tagPolicy.creator", ["servicePrincipals/client-123"]),
        ("roles/tagPolicy.manager", ["servicePrincipals/client-123"]),
    ]


def test_target_catalog_grants_brownfield_privileges():
    _account, workspace, _workspace_factory, factory = _fake()
    workspace.catalogs.get.return_value = SimpleNamespace(owner="someone-else@example.com")
    workspace.grants.get_effective.return_value = SimpleNamespace(
        privilege_assignments=[SimpleNamespace(
            privileges=[SimpleNamespace(privilege=Privilege.MANAGE)]
        )]
    )
    output = []

    assert bootstrap(
        _cfg(target_catalog="existing_catalog"),
        client_factory=factory,
        emit=output.append,
    ) == 0

    workspace.metastores.current.assert_called_once_with()
    workspace.grants.update.assert_called_once()
    catalog_call = workspace.grants.update.call_args.kwargs
    assert catalog_call["securable_type"] == "catalog"
    assert catalog_call["full_name"] == "existing_catalog"
    assert len(catalog_call["changes"]) == 1
    assert catalog_call["changes"][0].principal == "client-123"
    assert catalog_call["changes"][0].add == [
        Privilege.USE_CATALOG,
        Privilege.USE_SCHEMA,
        Privilege.SELECT,
        Privilege.MANAGE,
        Privilege.APPLY_TAG,
    ]
    assert any(
        "USE_CATALOG + USE_SCHEMA + SELECT + MANAGE + APPLY_TAG on catalog existing_catalog" in line
        for line in output
    )
    assert workspace.api_client.do.call_count == 2


def test_target_catalog_preflight_fails_before_sp_or_secret_creation():
    account, workspace, _workspace_factory, factory = _fake()
    workspace.catalogs.get.return_value = SimpleNamespace(owner="someone-else@example.com")
    _not_metastore_owner(workspace)

    with pytest.raises(RuntimeError, match="preflight failed.*catalog owner"):
        bootstrap(
            _cfg(target_catalog="existing_catalog"),
            client_factory=factory,
            emit=MagicMock(),
        )

    account.service_principals.list.assert_called_once_with(filter='displayName eq "deploy"')
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    account.workspace_assignment.update.assert_not_called()


def test_metastore_preflight_failure_happens_before_every_write():
    account, workspace, _workspace_factory, factory = _fake()
    _not_metastore_owner(workspace)
    workspace.grants.get_effective.return_value = SimpleNamespace(
        privilege_assignments=[]
    )

    with pytest.raises(RuntimeError, match=r"cannot grant CREATE CATALOG.*Nothing was changed"):
        bootstrap(_cfg(), client_factory=factory, emit=MagicMock())

    account.service_principals.list.assert_called_once_with(filter='displayName eq "deploy"')
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    account.api_client.do.assert_not_called()
    account.access_control.update_rule_set.assert_not_called()
    account.workspace_assignment.update.assert_not_called()
    workspace.grants.update.assert_not_called()


def test_missing_workspace_login_fails_before_sp_or_secret_creation():
    account, workspace, _workspace_factory, factory = _fake()
    workspace.current_user.me.side_effect = Unauthenticated("Invalid access token")

    with pytest.raises(RuntimeError, match=(
        r"cannot authenticate to workspace 123 .*databricks auth login --host "
        r"https://dbc.example.com"
    )):
        bootstrap(_cfg(), client_factory=factory, emit=MagicMock())

    account.service_principals.list.assert_called_once_with(filter='displayName eq "deploy"')
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_workspace_client_construction_auth_failure_is_actionable_and_exits_two(capsys):
    account = MagicMock()
    account.workspaces.get.return_value = SimpleNamespace(
        workspace_url="dbc.example.com"
    )
    workspace_factory = MagicMock(side_effect=ValueError(
        "default auth: cannot configure default credentials; "
        "Config: host=https://dbc.example.com, auth_type=databricks-cli"
    ))

    with patch(
        "scripts.bootstrap_sp._clients", return_value=(account, workspace_factory)
    ):
        result = main([
            "--account-id", "acct",
            "--workspace-id", "123",
            "--sp-name", "deploy",
            "--yes",
        ])

    assert result == 2
    assert (
        "cannot authenticate to workspace 123 (https://dbc.example.com). Run: "
        "databricks auth login --host https://dbc.example.com"
    ) in capsys.readouterr().err
    account.service_principals.list.assert_called_once_with(filter='displayName eq "deploy"')
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_dry_run_missing_workspace_credentials_is_not_reported_as_offline(capsys):
    account = MagicMock()
    account.service_principals.list.return_value = []
    account.workspaces.get.return_value = SimpleNamespace(
        workspace_url="dbc.example.com"
    )
    workspace_factory = MagicMock(side_effect=ValueError(
        "default auth: cannot configure default credentials; "
        "Config: host=https://dbc.example.com, auth_type=databricks-cli"
    ))

    with patch(
        "scripts.bootstrap_sp._clients", return_value=(account, workspace_factory)
    ):
        result = main([
            "--account-id", "acct", "--workspace-id", "123", "--dry-run",
        ])

    captured = capsys.readouterr()
    assert result == 2
    assert "cannot authenticate to workspace 123" in captured.err
    assert "DRY RUN OFFLINE" not in captured.out


def test_account_workspace_lookup_failure_is_not_reported_as_workspace_auth():
    account = MagicMock()
    account.workspaces.get.side_effect = RuntimeError("account lookup failed")

    with pytest.raises(RuntimeError, match="account lookup failed"):
        bootstrap(
            _cfg(),
            client_factory=lambda _cfg: (account, MagicMock()),
            emit=MagicMock(),
        )


def test_workspace_auth_available_allows_preflight_to_proceed():
    account, workspace, _workspace_factory, factory = _fake()
    bootstrap(
        _cfg(target_catalog="existing_catalog"),
        client_factory=factory,
        emit=MagicMock(),
    )
    account.service_principals.list.assert_called_once()
    assert workspace.current_user.me.call_count >= 1


def test_preflight_not_found_is_distinct_from_authority_failure():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.side_effect = NotFound(
        "Catalog existing_catalog does not exist.",
        error_code="CATALOG_DOES_NOT_EXIST",
    )
    with pytest.raises(RuntimeError, match=r"catalog 'existing_catalog' was not found.*Cause"):
        _preflight(workspace)


def test_preflight_authority_error_includes_cause():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.side_effect = PermissionDenied("grant denied")
    with pytest.raises(RuntimeError, match=r"lacks grant authority.*Cause: PermissionDenied: grant denied"):
        _preflight(workspace)
    workspace.catalogs.get.assert_called_once_with("existing_catalog")


def test_effective_grants_permission_denied_is_authority_failure():
    _account, workspace, _workspace_factory, _factory = _fake()
    workspace.catalogs.get.return_value = SimpleNamespace(owner="someone-else@example.com")
    _not_metastore_owner(workspace)
    workspace.grants.get_effective.side_effect = PermissionDenied("cannot inspect grants")

    with pytest.raises(
        RuntimeError,
        match=r"lacks MANAGE.*Cause: PermissionDenied: cannot inspect grants",
    ):
        _preflight(workspace)


@pytest.mark.parametrize(
    ("status", "body", "classifier", "expected_type"),
    [
        (401, b'{"error_code":"401","message":"Invalid access token"}',
         _is_auth_error, Unauthenticated),
        (404, b'{"error_code":"CATALOG_DOES_NOT_EXIST",'
              b'"message":"Catalog c does not exist."}', _is_not_found, NotFound),
    ],
)
def test_sdk_error_parser_classes_are_recognized(status, body, classifier, expected_type):
    response = requests.Response()
    response.status_code = status
    response._content = body
    response.headers["Content-Type"] = "application/json"
    response.url = "https://dbc.example.com/api/2.1/test"
    response.request = requests.Request("GET", response.url).prepare()

    error = _Parser().get_api_error(response)

    assert isinstance(error, expected_type)
    assert classifier(error)


def test_target_catalog_grant_fails_loudly_when_caller_lacks_authority():
    _account, workspace, _workspace_factory, factory = _fake()
    workspace.grants.update.side_effect = PermissionError("denied")

    with pytest.raises(RuntimeError, match="catalog owner.*SELECT, MANAGE, and APPLY TAG"):
        bootstrap(
            _cfg(target_catalog="existing_catalog"),
            client_factory=factory,
            emit=MagicMock(),
        )

    workspace.api_client.do.assert_called_once_with(
        "GET", "/api/2.0/serving-endpoints/custom-model"
    )


def test_existing_sp_and_grants_are_not_duplicated():
    account, _workspace, _workspace_factory, factory = _fake(
        existing=True, roles=("account_admin",)
    )
    principal = "servicePrincipals/client-123"
    account.access_control.get_rule_set.return_value = SimpleNamespace(
        etag="etag-1",
        grant_rules=[
            SimpleNamespace(role="roles/tagPolicy.creator", principals=[principal]),
            SimpleNamespace(role="roles/tagPolicy.manager", principals=[principal]),
        ],
    )
    output = []
    assert bootstrap(_cfg(), client_factory=factory, emit=output.append) == 0
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    account.api_client.do.assert_not_called()
    account.access_control.update_rule_set.assert_not_called()
    assert any("OAuth secret unchanged" in line for line in output)


def test_existing_workspace_admin_assignment_is_unchanged():
    account, _workspace, _workspace_factory, factory = _fake(existing=True)
    account.workspace_assignment.list.return_value = [SimpleNamespace(
        principal=SimpleNamespace(principal_id=42),
        permissions=[WorkspacePermission.ADMIN],
    )]
    output = []
    assert bootstrap(_cfg(), client_factory=factory, emit=output.append) == 0
    account.workspace_assignment.list.assert_called_once_with(workspace_id=123)
    account.workspace_assignment.update.assert_not_called()
    assert "UNCHANGED workspace 123: ADMIN (already granted)" in output
    assert not any("GRANTED workspace 123: ADMIN" in line for line in output)


def test_workspace_user_assignment_is_upgraded_to_admin():
    account, _workspace, _workspace_factory, factory = _fake(existing=True)
    account.workspace_assignment.list.return_value = [
        SimpleNamespace(principal=SimpleNamespace(principal_id=42),
                        permissions=[WorkspacePermission.USER]),
        SimpleNamespace(principal=SimpleNamespace(principal_id=7),
                        permissions=[WorkspacePermission.ADMIN]),
    ]
    output = []
    assert bootstrap(_cfg(), client_factory=factory, emit=output.append) == 0
    account.workspace_assignment.update.assert_called_once_with(
        workspace_id=123, principal_id=42, permissions=[WorkspacePermission.ADMIN],
    )
    assert "GRANTED workspace 123: ADMIN" in output


def _sp_catalog_effective(sp_privileges, caller_privileges=()):
    """get_effective for the SP (client-123) and the caller, by principal."""
    def effective(*, principal, **_kwargs):
        held = sp_privileges if principal == "client-123" else caller_privileges
        return SimpleNamespace(privilege_assignments=[SimpleNamespace(
            privileges=[SimpleNamespace(privilege=p) for p in held]
        )])
    return effective


def _no_catalog_authority(workspace):
    workspace.catalogs.get.return_value = SimpleNamespace(owner="someone-else@example.com")
    _not_metastore_owner(workspace)


def test_existing_sp_with_every_catalog_privilege_is_unchanged_without_authority():
    account, workspace, _workspace_factory, factory = _fake(
        existing=True, roles=("account_admin",)
    )
    _no_catalog_authority(workspace)
    workspace.catalogs.get.side_effect = PermissionDenied("no access")
    workspace.grants.get_effective.side_effect = _sp_catalog_effective([
        Privilege.USE_CATALOG, Privilege.USE_SCHEMA, Privilege.SELECT,
        Privilege.MANAGE, Privilege.APPLY_TAG,
    ])
    output = []

    assert bootstrap(
        _cfg(target_catalog="existing_catalog"), client_factory=factory, emit=output.append
    ) == 0

    workspace.grants.update.assert_not_called()
    workspace.catalogs.get.assert_not_called()
    assert any("catalog existing_catalog privileges UNCHANGED" in line for line in output)
    assert any(
        line.startswith("UNCHANGED workspace 123: USE_CATALOG + USE_SCHEMA + SELECT + "
                        "MANAGE + APPLY_TAG on catalog existing_catalog")
        for line in output
    )


def test_existing_sp_missing_select_is_granted_only_select():
    _account, workspace, _workspace_factory, factory = _fake(
        existing=True, roles=("account_admin",)
    )
    workspace.grants.get_effective.side_effect = _sp_catalog_effective([
        Privilege.USE_CATALOG, Privilege.USE_SCHEMA, Privilege.MANAGE, Privilege.APPLY_TAG,
    ])
    output = []

    assert bootstrap(
        _cfg(target_catalog="existing_catalog"), client_factory=factory, emit=output.append
    ) == 0

    workspace.grants.update.assert_called_once()
    change = workspace.grants.update.call_args.kwargs["changes"][0]
    assert change.principal == "client-123"
    assert change.add == [Privilege.SELECT]
    assert any("GRANTED workspace 123: SELECT on catalog existing_catalog" in line
               for line in output)


def test_existing_sp_missing_a_privilege_needs_caller_authority_before_any_write():
    account, workspace, _workspace_factory, factory = _fake(
        existing=True, roles=("account_admin",)
    )
    _no_catalog_authority(workspace)
    workspace.grants.get_effective.side_effect = _sp_catalog_effective([
        Privilege.USE_CATALOG, Privilege.USE_SCHEMA, Privilege.MANAGE, Privilege.APPLY_TAG,
    ])

    with pytest.raises(RuntimeError, match="preflight failed.*cannot grant SELECT on catalog"):
        bootstrap(
            _cfg(target_catalog="existing_catalog"), client_factory=factory, emit=MagicMock()
        )

    workspace.grants.update.assert_not_called()
    account.workspace_assignment.update.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    account.access_control.update_rule_set.assert_not_called()


def test_unreadable_sp_catalog_grants_fail_closed_to_a_full_grant():
    _account, workspace, _workspace_factory, factory = _fake(
        existing=True, roles=("account_admin",)
    )

    def effective(*, principal, **_kwargs):
        if principal == "client-123":
            raise PermissionDenied("cannot inspect another principal")
        return SimpleNamespace(privilege_assignments=[])

    workspace.grants.get_effective.side_effect = effective

    assert bootstrap(
        _cfg(target_catalog="existing_catalog"), client_factory=factory, emit=MagicMock()
    ) == 0

    assert workspace.grants.update.call_args.kwargs["changes"][0].add == [
        Privilege.USE_CATALOG, Privilege.USE_SCHEMA, Privilege.SELECT,
        Privilege.MANAGE, Privilege.APPLY_TAG,
    ]


def test_existing_sp_without_a_secret_mints_one_before_grants():
    account, _workspace, _workspace_factory, factory = _fake(
        existing=True, existing_secrets=False
    )
    account.api_client.do.side_effect = RuntimeError("grant failed")
    output = []
    with pytest.raises(RuntimeError, match="grant failed"):
        bootstrap(_cfg(), client_factory=factory, emit=output.append)
    account.service_principal_secrets.create.assert_called_once_with(service_principal_id=42)
    assert output.index("client_secret = super-secret") < next(
        index for index, line in enumerate(output) if line.startswith("SP reused")
    ) + 4


def test_secret_is_printed_once_and_never_repeated_in_summary():
    _account, _workspace, _workspace_factory, factory = _fake()
    output = []
    bootstrap(_cfg(), client_factory=factory, emit=output.append)
    assert [line for line in output if "super-secret" in line] == [
        "client_secret = super-secret"
    ]
    warning_index = next(
        index for index, line in enumerate(output) if line.startswith("WARNING: STORE THIS NOW")
    )
    assert output[warning_index + 2] == "client_secret = super-secret"
    assert 'databricks_client_secret = "<newly-minted secret shown above>"' in output


def _mode(path):
    return stat.S_IMODE(path.stat().st_mode)


def test_copy_auth_replaces_destination_symlink_without_overwriting_target(tmp_path):
    source = tmp_path / "provisioned/account/auth.auto.tfvars"
    dev_auth = tmp_path / "envs/dev/auth.auto.tfvars"
    account_auth = tmp_path / "envs/account/auth.auto.tfvars"
    source.parent.mkdir(parents=True)
    dev_auth.parent.mkdir(parents=True)
    account_auth.parent.mkdir(parents=True)
    source.write_text('databricks_workspace_host = "https://account.example"\n')
    dev_auth.write_text('databricks_workspace_host = "https://dev.example"\n')
    account_auth.symlink_to(Path("../dev/auth.auto.tfvars"))

    copy_auth_tfvars(source, account_auth)

    assert not account_auth.is_symlink()
    assert account_auth.read_text() == source.read_text()
    assert dev_auth.read_text() == 'databricks_workspace_host = "https://dev.example"\n'
    assert _mode(account_auth) == 0o600


def test_ensure_template_fchmod_overrides_restrictive_umask(tmp_path):
    template = tmp_path / "template"
    template.write_text('databricks_client_secret = ""\n')
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    previous_umask = os.umask(0o400)
    try:
        ensure_template(auth, template)
    finally:
        os.umask(previous_umask)
        auth.parent.parent.chmod(0o700)
        auth.parent.chmod(0o700)

    assert _mode(auth) == 0o600


def test_write_auth_file_writes_secret_private_without_printing_value(tmp_path):
    _account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    output = []

    assert bootstrap(
        _cfg(auth_file=auth),
        client_factory=factory,
        emit=output.append,
    ) == 0

    text = auth.read_text()
    assert _mode(auth) == 0o600
    assert 'databricks_account_id    = "acct"' in text
    assert 'databricks_client_id     = "client-123"' in text
    assert 'databricks_client_secret = "super-secret"' in text
    assert 'databricks_workspace_host = "https://dbc.example.com"' in text
    assert 'databricks_workspace_id   = "123"' in text
    assert not any("super-secret" in line for line in output)
    assert "secret_id = secret-id" in output
    assert "expires_at = 2099-01-01T00:00:00Z" in output
    assert any(f"credentials were written to {auth}" in line for line in output)
    assert not any("newly-minted secret shown above" in line for line in output)
    assert 'deployer_principal_id = "client-123"' in output


def test_write_auth_file_tightens_existing_template_before_replace(tmp_path, capsys):
    _account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text('databricks_client_secret = ""\n')
    auth.chmod(0o644)

    bootstrap(_cfg(auth_file=auth), client_factory=factory, emit=MagicMock())

    assert _mode(auth) == 0o600
    assert 'databricks_client_secret = "super-secret"' in auth.read_text()
    assert "tightening to 0600" in capsys.readouterr().err


def test_write_auth_file_refuses_symlink(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    target = tmp_path / "outside.auto.tfvars"
    target.write_text('databricks_client_secret = ""\n')
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.symlink_to(target)

    with pytest.raises(RuntimeError, match="symlink; refusing"):
        bootstrap(_cfg(auth_file=auth), client_factory=factory, emit=MagicMock())

    assert "super-secret" not in target.read_text()
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    account.api_client.do.assert_not_called()


def test_write_auth_file_refuses_filled_secret_without_force(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text('databricks_client_secret = "old-secret"\n')
    auth.chmod(0o600)

    with pytest.raises(RuntimeError, match="already contains a client secret"):
        bootstrap(_cfg(auth_file=auth), client_factory=factory, emit=MagicMock())

    assert "old-secret" in auth.read_text()
    assert "super-secret" not in auth.read_text()
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()
    account.api_client.do.assert_not_called()


def test_write_auth_file_refuses_symlink_parent_before_minting(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    outside = tmp_path / "outside"
    outside.mkdir()
    env_dir = tmp_path / "envs/dev"
    env_dir.parent.mkdir()
    env_dir.symlink_to(outside, target_is_directory=True)

    with pytest.raises(RuntimeError, match="is a symlink; refusing"):
        bootstrap(
            _cfg(auth_file=env_dir / "auth.auto.tfvars"),
            client_factory=factory,
            emit=MagicMock(),
        )

    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_write_auth_file_preserves_azure_account_host_and_comments(tmp_path):
    _account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text(
        '# Azure account endpoint\n'
        'databricks_account_host = "https://accounts.azuredatabricks.net"\n'
        'databricks_client_secret = ""\n'
        '# user-managed setting\n'
        'custom_auth_setting = "keep-me"\n'
    )
    auth.chmod(0o600)

    bootstrap(_cfg(auth_file=auth), client_factory=factory, emit=MagicMock())

    text = auth.read_text()
    assert '# Azure account endpoint\n' in text
    assert 'databricks_account_host = "https://accounts.azuredatabricks.net"\n' in text
    assert '# user-managed setting\ncustom_auth_setting = "keep-me"\n' in text


@pytest.mark.parametrize(
    "secret_line",
    [
        'databricks_client_secret = "old-secret"\r\n',
        'databricks_client_secret = <<EOF\nold-secret\nEOF\n',
    ],
)
def test_write_auth_file_refuses_nonempty_crlf_or_heredoc_secret_before_minting(
    tmp_path, secret_line
):
    account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_bytes(secret_line.encode())
    auth.chmod(0o600)

    with pytest.raises(RuntimeError, match="client secret"):
        bootstrap(_cfg(auth_file=auth), client_factory=factory, emit=MagicMock())

    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_write_auth_file_dry_run_refuses_filled_secret_before_api_calls(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text('databricks_client_secret = "old-secret"\n')
    auth.chmod(0o600)

    with pytest.raises(RuntimeError, match="already contains a client secret"):
        bootstrap(
            _cfg(auth_file=auth, dry_run=True),
            client_factory=factory,
            emit=MagicMock(),
        )

    account.service_principals.list.assert_not_called()
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_write_auth_file_dry_run_refuses_symlink_before_api_calls(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    target = tmp_path / "outside.auto.tfvars"
    target.write_text('databricks_client_secret = ""\n')
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.symlink_to(target)

    with pytest.raises(RuntimeError, match="symlink; refusing"):
        bootstrap(
            _cfg(auth_file=auth, dry_run=True),
            client_factory=factory,
            emit=MagicMock(),
        )

    assert "super-secret" not in target.read_text()
    account.service_principals.list.assert_not_called()
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_write_auth_file_dry_run_refuses_symlink_parent_before_api_calls(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    outside = tmp_path / "outside"
    outside.mkdir()
    env_dir = tmp_path / "envs/dev"
    env_dir.parent.mkdir()
    env_dir.symlink_to(outside, target_is_directory=True)

    with pytest.raises(RuntimeError, match="is a symlink; refusing"):
        bootstrap(
            _cfg(auth_file=env_dir / "auth.auto.tfvars", dry_run=True),
            client_factory=factory,
            emit=MagicMock(),
        )

    account.service_principals.list.assert_not_called()
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_write_auth_file_dry_run_refuses_unparseable_secret_before_api_calls(tmp_path):
    account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text('databricks_client_secret = old-secret\n')
    auth.chmod(0o600)

    with pytest.raises(RuntimeError, match="unparseable secret assignment"):
        bootstrap(
            _cfg(auth_file=auth, dry_run=True),
            client_factory=factory,
            emit=MagicMock(),
        )

    account.service_principals.list.assert_not_called()
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.create.assert_not_called()


def test_write_auth_file_refusal_tightens_existing_filled_secret(tmp_path, capsys):
    _account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text('databricks_client_secret = "old-secret"\n')
    auth.chmod(0o644)

    with pytest.raises(RuntimeError, match="already contains a client secret"):
        bootstrap(_cfg(auth_file=auth), client_factory=factory, emit=MagicMock())

    assert _mode(auth) == 0o600
    assert "old-secret" in auth.read_text()
    assert "tightening to 0600" in capsys.readouterr().err


def test_write_auth_file_force_replaces_filled_secret(tmp_path):
    _account, _workspace, _workspace_factory, factory = _fake()
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    auth.parent.mkdir(parents=True)
    auth.write_text('databricks_client_secret = "old-secret"\n')
    auth.chmod(0o600)

    bootstrap(
        _cfg(auth_file=auth, force_auth_file=True),
        client_factory=factory,
        emit=MagicMock(),
    )

    text = auth.read_text()
    assert "old-secret" not in text
    assert 'databricks_client_secret = "super-secret"' in text


def test_write_auth_file_subprocess_does_not_leak_fake_secret(tmp_path):
    auth = tmp_path / "envs/dev/auth.auto.tfvars"
    fake_secret = "fake-secret-subprocess-value"
    script = r'''
import os
import sys
import types
from types import SimpleNamespace
from unittest.mock import MagicMock

catalog = types.ModuleType("databricks.sdk.service.catalog")
class Privilege:
    CREATE_CATALOG = "CREATE_CATALOG"
    def __class_getitem__(cls, name):
        return name
class PermissionsChange:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)
catalog.Privilege = Privilege
catalog.PermissionsChange = PermissionsChange

iam = types.ModuleType("databricks.sdk.service.iam")
class WorkspacePermission:
    ADMIN = "ADMIN"
class GrantRule:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)
class RuleSetUpdateRequest:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)
iam.WorkspacePermission = WorkspacePermission
iam.GrantRule = GrantRule
iam.RuleSetUpdateRequest = RuleSetUpdateRequest

sys.modules["databricks"] = types.ModuleType("databricks")
sys.modules["databricks.sdk"] = types.ModuleType("databricks.sdk")
sys.modules["databricks.sdk.service"] = types.ModuleType("databricks.sdk.service")
sys.modules["databricks.sdk.service.catalog"] = catalog
sys.modules["databricks.sdk.service.iam"] = iam

from scripts import bootstrap_sp

account = MagicMock()
sp = SimpleNamespace(id="42", application_id="client-123", roles=[])
account.service_principals.list.return_value = []
account.service_principals.create.return_value = sp
account.service_principal_secrets.list.return_value = []
account.service_principal_secrets.create.return_value = SimpleNamespace(
    secret=os.environ["FAKE_BOOTSTRAP_SECRET"], id="sec-1", expire_time="2099"
)
account.access_control.get_rule_set.return_value = SimpleNamespace(etag="e", grant_rules=[])
account.workspaces.get.return_value = SimpleNamespace(workspace_url="dbc.example.com")
account.workspace_assignment.list.return_value = []

workspace = MagicMock()
workspace.current_user.me.return_value = SimpleNamespace(
    user_name="caller@example.com", groups=[SimpleNamespace(display="admins")]
)
workspace.metastores.current.return_value = SimpleNamespace(metastore_id="meta-1")
workspace.metastores.get.return_value = SimpleNamespace(owner="caller@example.com")
workspace.api_client.do.side_effect = [
    {"id": "endpoint-1"},
    None,
]
workspace_factory = MagicMock(return_value=workspace)
bootstrap_sp._clients = lambda _cfg: (account, workspace_factory)
raise SystemExit(bootstrap_sp.main([
    "--account-id", "acct",
    "--workspace-id", "123",
    "--sp-name", "deploy",
    "--yes",
    "--write-auth-file", sys.argv[1],
]))
'''
    env = {
        **os.environ,
        "PYTHONPATH": str(SHARED_ROOT),
        "FAKE_BOOTSTRAP_SECRET": fake_secret,
    }

    result = subprocess.run(
        [sys.executable, "-c", script, str(auth)],
        text=True,
        capture_output=True,
        env=env,
    )

    assert result.returncode == 0, result.stderr
    assert fake_secret not in result.stdout
    assert fake_secret not in result.stderr
    assert fake_secret in auth.read_text()
    assert _mode(auth) == 0o600


def test_dry_run_says_a_missing_sp_would_be_created_and_how_to_select_another_name():
    account, _workspace, _factory, factory = _fake(existing=False)
    output = []

    assert bootstrap(_cfg(dry_run=True), client_factory=factory, emit=output.append) == 0

    assert any(line.startswith("PLAN RESOLVED service principal: none is named 'deploy', so apply would CREATE")
               and "pass SP_NAME=<that exact name>" in line for line in output), output
    not_checked = [line for line in output if line.startswith("PLAN NOT CHECKED:")]
    assert not_checked == [
        "PLAN NOT CHECKED: Account Admin role, account tag-policy creator and manager roles, "
        "workspace ADMIN. Apply grants only what is missing and reports each as GRANTED or UNCHANGED."
    ]
    assert output[-1] == "DRY RUN: read-only preflight passed; no changes were made."
    account.service_principals.create.assert_not_called()
    account.service_principal_secrets.list.assert_not_called()
    account.workspace_assignment.update.assert_not_called()


@pytest.mark.parametrize("rotate", [False, True])
def test_dry_run_names_the_reused_sp_and_what_it_did_not_check(rotate):
    account, _workspace, _factory, factory = _fake(existing=True)
    output = []

    assert bootstrap(_cfg(dry_run=True, rotate_secret=rotate), client_factory=factory, emit=output.append) == 0

    assert "PLAN RESOLVED service principal: reuse 'deploy' (client_id=client-123)" in output
    not_checked = next(line for line in output if line.startswith("PLAN NOT CHECKED:"))
    assert "Account Admin role" in not_checked and "workspace ADMIN" in not_checked
    assert ("whether the reused SP already has a secret" in not_checked) is (not rotate)
    account.service_principal_secrets.create.assert_not_called()
    account.access_control.update_rule_set.assert_not_called()
