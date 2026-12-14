import os
import stat
import subprocess
import uuid
from types import SimpleNamespace

import pytest

from scripts import provision_test_env


ROOT = provision_test_env.MODULE_ROOT.parent


def test_write_auth_file_is_owner_only(tmp_path, monkeypatch):
    monkeypatch.setattr(provision_test_env, "ENVS_DIR", tmp_path)

    auth_file = provision_test_env._write_auth_file(
        "dev", "account", "client", "secret", 123, "https://workspace.example"
    )

    assert stat.S_IMODE(auth_file.stat().st_mode) == 0o600


class _AccountAPI:
    def __init__(self, response=None):
        self.response = response or {
            "policy": {
                "policy_id": "policy-123",
                "policy_name": "genierails-ci-run123",
            }
        }
        self.calls = []

    def do(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        return self.response


def _client(api):
    return SimpleNamespace(
        api_client=api,
        config=SimpleNamespace(account_id="account-123"),
    )


def test_aws_provision_creates_workspace_bound_serverless_budget_policy():
    api = _AccountAPI()
    state = {
        "cloud_provider": "aws",
        "workspace_id": 12345,
        "run_id": "run123",
    }

    provision_test_env._provision_aws_serverless_budget_policy(_client(api), state)

    assert len(api.calls) == 1
    method, path, call = api.calls[0]
    assert method == "POST"
    assert path == "/api/2.1/accounts/account-123/budget-policies"
    assert call["headers"] == {"X-Databricks-Org-Id": "12345"}
    assert call["body"]["policy"] == {
        "policy_name": "genierails-ci-run123",
        "binding_workspace_ids": [12345],
        "custom_tags": [{"key": "genierails_ci", "value": "run123"}],
    }
    uuid.UUID(call["body"]["request_id"])
    assert state["serverless_budget_policy_id"] == "policy-123"
    assert state["serverless_budget_policy_name"] == "genierails-ci-run123"


def test_azure_provision_does_not_touch_serverless_budget_policies():
    api = _AccountAPI()
    state = {
        "cloud_provider": "azure",
        "workspace_id": 12345,
        "run_id": "run123",
    }

    provision_test_env._provision_aws_serverless_budget_policy(_client(api), state)

    assert api.calls == []
    assert "serverless_budget_policy_id" not in state


def test_aws_provision_fails_if_policy_creation_returns_no_id():
    api = _AccountAPI(response={"policy": {"policy_name": "genierails-ci-run123"}})
    state = {
        "cloud_provider": "aws",
        "workspace_id": 12345,
        "run_id": "run123",
    }

    with pytest.raises(RuntimeError, match="no serverless usage policy ID"):
        provision_test_env._provision_aws_serverless_budget_policy(_client(api), state)


def test_aws_teardown_deletes_only_policy_recorded_in_state():
    api = _AccountAPI()
    state = {
        "cloud_provider": "aws",
        "workspace_id": 12345,
        "serverless_budget_policy_id": "policy-123",
    }

    provision_test_env._teardown_aws_serverless_budget_policy(_client(api), state)

    assert api.calls == [
        (
            "DELETE",
            "/api/2.1/accounts/account-123/budget-policies/policy-123",
            {"headers": {"X-Databricks-Org-Id": "12345"}},
        )
    ]


def test_azure_teardown_does_not_touch_serverless_budget_policies():
    api = _AccountAPI()

    provision_test_env._teardown_aws_serverless_budget_policy(
        _client(api),
        {"cloud_provider": "azure", "serverless_budget_policy_id": "policy-123"},
    )

    assert api.calls == []


def test_policy_tfvar_is_written_only_for_aws_test_environments():
    assert provision_test_env._serverless_usage_policy_tfvar(
        {
            "cloud_provider": "aws",
            "serverless_budget_policy_id": "policy-123",
        }
    ) == 'serverless_usage_policy_id = "policy-123"\n'
    assert provision_test_env._serverless_usage_policy_tfvar(
        {
            "cloud_provider": "azure",
            "serverless_budget_policy_id": "policy-123",
        }
    ) == ""


def _clean_env(**updates):
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in ("MAKEFLAGS", "MAKELEVEL", "GNUMAKEFLAGS")
    }
    env.update(updates)
    return env


def test_test_ci_tears_down_after_integration_failure(tmp_path):
    log = tmp_path / "python.log"
    stub_dir = tmp_path / "bin"
    stub_dir.mkdir()
    python = stub_dir / "python3"
    python.write_text(
        "#!/bin/sh\n"
        "case \"$*\" in\n"
        "  *\"check_deps.py\"*) exit 0 ;;\n"
        "  *\"databricks_compute.py\"*) exit 0 ;;\n"
        "  *\"ci_guard.py ci-status\"*) echo genierails-ci-status:v1:not-ci; exit 0 ;;\n"
        "  *\"ci_guard.py apply\"*) echo genierails-ci-guard:v1:allowed; exit 0 ;;\n"
        "  *\"-m pytest tests/\"*) exit 0 ;;\n"
        "  *\"provision_test_env.py provision\"*) echo provision >> \"$GENIERAILS_STUB_LOG\"; exit 0 ;;\n"
        "  *\"run_integration_tests.py\"*) echo integration >> \"$GENIERAILS_STUB_LOG\"; exit 7 ;;\n"
        "  *\"provision_test_env.py teardown\"*) echo teardown >> \"$GENIERAILS_STUB_LOG\"; exit 0 ;;\n"
        "esac\n"
        "echo unexpected:$* >> \"$GENIERAILS_STUB_LOG\"\n"
        "exit 99\n"
    )
    python.chmod(0o755)
    account_env = tmp_path / "account-admin.aws.env"
    account_env.write_text("DATABRICKS_ACCOUNT_ID=a\n")
    cloud_root = tmp_path / "aws"
    cloud_root.mkdir()

    result = subprocess.run(
        [
            "make",
            "--no-print-directory",
            "test-ci",
            f"CLOUD_ROOT={cloud_root}",
            f"SHARED_ROOT={ROOT / 'shared'}",
            f"ACCOUNT_ADMIN_ENV={account_env}",
        ],
        cwd=ROOT / "aws",
        text=True,
        capture_output=True,
        env=_clean_env(
            PATH=f"{stub_dir}{os.pathsep}{os.environ['PATH']}",
            GENIERAILS_STUB_LOG=str(log),
            GENIERAILS_ALLOW_CI_APPLY="1",
        ),
    )

    assert result.returncode != 0, result.stdout + result.stderr
    assert "Error 7" in result.stderr
    assert log.read_text().splitlines() == ["provision", "integration", "teardown"]
    assert "CI Pipeline FAILED (integration tests)" in result.stdout


def test_aws_storage_setup_persists_state_after_each_created_resource(monkeypatch):
    from scripts.cloud_providers import aws_provider

    class _Session:
        def client(self, name, region_name=None):
            assert name == "sts"
            return SimpleNamespace(get_caller_identity=lambda: {"Account": "123456789012"})

    snapshots = []
    state = {"run_id": "abc123", "cloud_provider": "aws"}
    monkeypatch.setattr(aws_provider, "_ensure_boto3", lambda: None)
    monkeypatch.setattr(aws_provider, "_aws_session", lambda cfg, region: _Session())
    monkeypatch.setattr(aws_provider, "_ensure_s3_bucket", lambda cfg, bucket, region: True)
    monkeypatch.setattr(
        aws_provider,
        "_create_uc_iam_role",
        lambda **kwargs: "arn:aws:iam::123456789012:role/genie-test-uc-role-abc123",
    )
    monkeypatch.setattr(aws_provider.time, "sleep", lambda _seconds: None)

    result = aws_provider.AWSProvider().setup_storage(
        {},
        "abc123",
        "us-east-1",
        "databricks-account",
        state=state,
        save_state=lambda current: snapshots.append(dict(current)),
    )

    assert result.bucket_name == "genie-uc-test-123456789012-abc123"
    assert snapshots[0]["bucket_name"] == "genie-uc-test-123456789012-abc123"
    assert snapshots[0]["bucket_created"] is True
    assert "iam_role_name" not in snapshots[0]
    assert snapshots[1]["iam_role_name"] == "genie-test-uc-role-abc123"
    assert "iam_role_arn" not in snapshots[1]
    assert snapshots[2]["iam_role_arn"].endswith(":role/genie-test-uc-role-abc123")


def test_aws_teardown_keeps_failed_delete_entries(monkeypatch):
    from scripts.cloud_providers import aws_provider

    state = {
        "iam_role_name": "genie-test-uc-role-run",
        "iam_role_arn": "arn",
        "bucket_name": "bucket",
        "bucket_created": True,
        "ext_loc_prefix": "genie-test-run",
        "region": "us-east-1",
    }
    monkeypatch.setattr(aws_provider, "_delete_iam_role", lambda *args: None)
    monkeypatch.setattr(aws_provider, "_delete_s3_prefix", lambda *args: None)

    def fail_bucket(*_args):
        raise RuntimeError("bucket still has objects")

    monkeypatch.setattr(aws_provider, "_delete_s3_bucket", fail_bucket)

    failures = aws_provider.AWSProvider().teardown_storage({}, state)

    assert failures == ["S3 bucket s3://bucket: bucket still has objects"]
    assert "iam_role_name" not in state
    assert "ext_loc_prefix" not in state
    assert state["bucket_name"] == "bucket"
    assert state["bucket_created"] is True


class _DeleteAPI:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    def delete(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self.fail:
            raise RuntimeError("delete denied")


class _TeardownAccountClient:
    def __init__(self, *, storage_delete_fails=False):
        self.storage_credentials = _DeleteAPI(fail=storage_delete_fails)
        self.metastore_assignments = _DeleteAPI()
        self.metastores = _DeleteAPI()
        self.groups = _DeleteAPI()
        self.workspaces = _DeleteAPI()


class _TeardownProvider:
    account_host = "https://accounts.cloud.databricks.com"

    def __init__(self, failures=()):
        self.failures = list(failures)

    def teardown_storage(self, _cfg, _state):
        return list(self.failures)


def _run_teardown(monkeypatch, state, account_client, provider):
    saved = []
    cleared = []
    import databricks.sdk

    monkeypatch.setattr(provision_test_env, "_load_state", lambda: state)
    monkeypatch.setattr(provision_test_env, "_save_state", lambda current: saved.append(dict(current)))
    monkeypatch.setattr(provision_test_env, "_clear_state", lambda: cleared.append(True))
    monkeypatch.setattr(provision_test_env, "_load_config", lambda _path: {"DATABRICKS_CLIENT_SECRET": "secret"})
    monkeypatch.setattr(provision_test_env, "_get_cloud_provider", lambda _cfg: provider)
    monkeypatch.setattr(databricks.sdk, "AccountClient", lambda **_kwargs: account_client)
    return saved, cleared


def test_storage_credential_delete_error_is_nonzero_and_keeps_record(monkeypatch):
    state = {
        "cloud_provider": "aws",
        "workspace_id": 123,
        "workspace_name": "ws",
        "metastore_id": "ms",
        "metastore_name": "metastore",
        "account_id": "account",
        "sp_client_id": "client",
        "storage_credential_name": "test-ext-loc-cred",
        "storage_credential_id": "cred-id",
    }
    saved, cleared = _run_teardown(
        monkeypatch,
        state,
        _TeardownAccountClient(storage_delete_fails=True),
        _TeardownProvider(),
    )

    with pytest.raises(SystemExit) as exc:
        provision_test_env.cmd_teardown()

    assert exc.value.code == 1
    assert cleared == []
    assert saved[-1]["storage_credential_name"] == "test-ext-loc-cred"
    assert saved[-1]["storage_credential_id"] == "cred-id"


def test_successful_teardown_removes_entries_and_clears_state(monkeypatch):
    state = {
        "cloud_provider": "aws",
        "workspace_id": 123,
        "workspace_name": "ws",
        "workspace_host": "https://ws",
        "metastore_id": "ms",
        "metastore_name": "metastore",
        "ext_loc_url": "s3://bucket/prefix",
        "account_id": "account",
        "sp_client_id": "client",
        "admin_group_id": "group-id",
        "admin_group_name": "admins",
        "storage_credential_name": "test-ext-loc-cred",
        "storage_credential_id": "cred-id",
    }
    _saved, cleared = _run_teardown(
        monkeypatch,
        state,
        _TeardownAccountClient(),
        _TeardownProvider(),
    )

    provision_test_env.cmd_teardown()

    assert cleared == [True]
    assert "storage_credential_name" not in state
    assert "metastore_id" not in state
    assert "admin_group_id" not in state
    assert "workspace_id" not in state
