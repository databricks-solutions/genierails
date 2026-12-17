import os
import json
import signal
import stat
import subprocess
import time
import uuid
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.errors.parser import _Parser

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


def test_test_ci_tears_down_after_provision_failure_and_preserves_exit(tmp_path):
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
        "  *\"provision_test_env.py provision\"*) echo provision >> \"$GENIERAILS_STUB_LOG\"; exit 23 ;;\n"
        "  *\"provision_test_env.py teardown\"*) echo teardown >> \"$GENIERAILS_STUB_LOG\"; exit 0 ;;\n"
        "  *\"run_integration_tests.py\"*) echo integration >> \"$GENIERAILS_STUB_LOG\"; exit 0 ;;\n"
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
    assert "Error 23" in result.stderr
    assert log.read_text().splitlines() == ["provision", "teardown"]
    assert "Provisioning failed (exit 23). Running teardown" in result.stdout


@pytest.mark.parametrize(("sig", "exit_code"), [(signal.SIGINT, 130), (signal.SIGTERM, 143)])
def test_test_ci_signal_trap_tears_down_after_provision(tmp_path, sig, exit_code):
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
        "  *\"run_integration_tests.py\"*) echo integration >> \"$GENIERAILS_STUB_LOG\"; sleep 30; exit 0 ;;\n"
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
    proc = subprocess.Popen(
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
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=_clean_env(
            PATH=f"{stub_dir}{os.pathsep}{os.environ['PATH']}",
            GENIERAILS_STUB_LOG=str(log),
            GENIERAILS_ALLOW_CI_APPLY="1",
        ),
        start_new_session=True,
    )
    try:
        deadline = time.time() + 60  # generous: the full suite runs this under heavy -n auto load
        while time.time() < deadline:
            if log.exists() and "integration" in log.read_text():
                break
            time.sleep(0.05)
        else:
            raise AssertionError("integration phase did not start")
        os.killpg(proc.pid, sig)
        stdout, stderr = proc.communicate(timeout=60)
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.communicate()

    assert proc.returncode != 0, stdout + stderr
    assert f"Error {exit_code}" in stderr
    assert log.read_text().splitlines() == ["provision", "integration", "teardown"]
    assert f"Received SIG{sig.name.removeprefix('SIG')}" in stdout


def test_save_state_uses_atomic_replace_and_writes_valid_json(tmp_path, monkeypatch):
    state_file = tmp_path / ".test_env_state.aws.json"
    replace_calls = []
    real_replace = os.replace
    monkeypatch.setattr(provision_test_env, "STATE_FILE", state_file)

    def recording_replace(src, dst):
        replace_calls.append((src, dst))
        real_replace(src, dst)

    monkeypatch.setattr(provision_test_env.os, "replace", recording_replace)

    provision_test_env._save_state({"workspace_id": 123})

    assert replace_calls
    assert replace_calls[-1][1] == state_file
    assert json.loads(state_file.read_text()) == {"workspace_id": 123}
    assert not list(tmp_path.glob(f".{state_file.name}.*.tmp"))


def test_teardown_refuses_corrupt_state_file(tmp_path, monkeypatch):
    state_file = tmp_path / ".test_env_state.aws.json"
    state_file.write_text("{not json")
    monkeypatch.setattr(provision_test_env, "STATE_FILE", state_file)

    with pytest.raises(SystemExit) as exc:
        provision_test_env.cmd_teardown()

    assert exc.value.code == 1
    assert state_file.read_text() == "{not json"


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


def _aws_client_error(code, status, message):
    return ClientError(
        {
            "Error": {"Code": code, "Message": message},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        "DeleteTestResource",
    )


def test_aws_teardown_treats_not_found_as_success(monkeypatch):
    from scripts.cloud_providers import aws_provider

    state = {
        "iam_role_name": "genie-test-uc-role-run",
        "iam_role_arn": "arn",
        "bucket_name": "bucket",
        "bucket_created": True,
        "ext_loc_prefix": "genie-test-run",
        "region": "us-east-1",
    }
    monkeypatch.setattr(
        aws_provider,
        "_delete_iam_role",
        lambda *args: (_ for _ in ()).throw(_aws_client_error("NoSuchEntity", 400, "role missing")),
    )
    monkeypatch.setattr(
        aws_provider,
        "_delete_s3_prefix",
        lambda *args: (_ for _ in ()).throw(_aws_client_error("NoSuchBucket", 404, "bucket missing")),
    )
    monkeypatch.setattr(
        aws_provider,
        "_delete_s3_bucket",
        lambda *args: (_ for _ in ()).throw(_aws_client_error("404", 404, "bucket missing")),
    )

    failures = aws_provider.AWSProvider().teardown_storage({}, state)

    assert failures == []
    assert "iam_role_name" not in state
    assert "iam_role_arn" not in state
    assert "ext_loc_prefix" not in state
    assert "bucket_name" not in state
    assert "bucket_created" not in state


def test_aws_access_denied_with_404_in_message_is_not_not_found(monkeypatch):
    from scripts.cloud_providers import aws_provider

    state = {
        "iam_role_name": "genie-test-uc-role-run404",
        "iam_role_arn": "arn",
        "region": "us-east-1",
    }
    error = _aws_client_error(
        "AccessDenied",
        403,
        "User arn:aws:sts::123404567890:assumed-role/ci/x cannot delete role genie-test-uc-role-run404",
    )
    monkeypatch.setattr(aws_provider, "_delete_iam_role", lambda *args: (_ for _ in ()).throw(error))

    failures = aws_provider.AWSProvider().teardown_storage({}, state)

    assert len(failures) == 1
    assert failures[0].startswith("IAM role genie-test-uc-role-run404:")
    assert state["iam_role_name"] == "genie-test-uc-role-run404"
    assert state["iam_role_arn"] == "arn"


class _DeleteAPI:
    def __init__(self, fail=False, error=None):
        self.fail = fail
        self.error = error or RuntimeError("delete denied")
        self.calls = []

    def delete(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self.fail:
            raise self.error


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


def test_storage_credential_not_found_is_success_and_drops_record(monkeypatch):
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
    account_client = _TeardownAccountClient()
    account_client.storage_credentials = _DeleteAPI(
        fail=True,
        error=NotFound("Storage Credential 'test-ext-loc-cred' does not exist."),
    )
    _saved, cleared = _run_teardown(
        monkeypatch,
        state,
        account_client,
        _TeardownProvider(),
    )

    provision_test_env.cmd_teardown()

    assert cleared == [True]
    assert "storage_credential_name" not in state
    assert "storage_credential_id" not in state


def _sdk_error(status, body):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    response.headers["Content-Type"] = "application/json"
    response.url = "https://dbc.example.com/api/2.1/test"
    response.request = requests.Request("GET", response.url).prepare()
    return _Parser().get_api_error(response)


@pytest.mark.parametrize(
    "body",
    [
        {"error_code": "METASTORE_DOES_NOT_EXIST", "message": "Metastore 'm' does not exist."},
        {
            "error_code": "STORAGE_CREDENTIAL_DOES_NOT_EXIST",
            "message": "Storage Credential 'c' does not exist.",
        },
        {"error_code": "NOT_FOUND", "message": "Policy p does not exist."},
    ],
)
def test_sdk_parser_not_found_errors_are_not_found(body):
    error = _sdk_error(404, body)

    assert isinstance(error, NotFound)
    assert provision_test_env._is_not_found_error(error) is True


def test_permission_denied_not_found_text_is_not_not_found():
    error = PermissionDenied("principal was not found in workspace run 404")

    assert provision_test_env._is_not_found_error(error) is False


_FULL_AWS_TEARDOWN_STATE = {
    "cloud_provider": "aws",
    "workspace_id": 404,
    "workspace_name": "genie-test-ws-run404",
    "workspace_host": "https://dbc-404.cloud.databricks.com",
    "metastore_id": "ms-404",
    "metastore_name": "genie-test-ms-run404",
    "ext_loc_url": "s3://bucket/genie-test-run404",
    "account_id": "account-404",
    "sp_client_id": "client",
    "admin_group_id": "group-404",
    "admin_group_name": "genie-test-admins-run404",
    "storage_credential_name": "genie-test-cred-run404",
    "storage_credential_id": "cred-404",
    "iam_role_name": "genie-test-uc-role-run404",
    "iam_role_arn": "arn:aws:iam::123404567890:role/genie-test-uc-role-run404",
    "bucket_name": "genie-test-bucket-run404",
    "bucket_created": True,
    "ext_loc_prefix": "genie-test-run404",
    "region": "us-east-1",
}


def test_access_denied_mentioning_404_keeps_every_record_and_fails_teardown(monkeypatch):
    """A permission error whose text contains '404' must never count as already-deleted."""
    from scripts.cloud_providers import aws_provider

    state = dict(_FULL_AWS_TEARDOWN_STATE)
    aws_denied = _aws_client_error(
        "AccessDenied",
        403,
        "User arn:aws:sts::123404567890:assumed-role/ci/run404 is not authorized; 404",
    )
    for name in ("_delete_iam_role", "_delete_s3_prefix", "_delete_s3_bucket"):
        monkeypatch.setattr(aws_provider, name, lambda *args, _e=aws_denied: (_ for _ in ()).throw(_e))
    dbx_denied = _sdk_error(
        403,
        {"error_code": "PERMISSION_DENIED", "message": "Principal for account-404 run404 not found (404)"},
    )
    assert isinstance(dbx_denied, PermissionDenied)
    account_client = _TeardownAccountClient()
    for api in ("storage_credentials", "metastores", "groups", "workspaces"):
        setattr(account_client, api, _DeleteAPI(fail=True, error=dbx_denied))
    saved, cleared = _run_teardown(monkeypatch, state, account_client, aws_provider.AWSProvider())

    with pytest.raises(SystemExit) as exc:
        provision_test_env.cmd_teardown()

    assert exc.value.code == 1
    assert cleared == []
    for key, value in _FULL_AWS_TEARDOWN_STATE.items():
        assert state.get(key) == value, key
        assert saved[-1].get(key) == value, key


_SCIM_GROUP_NOT_FOUND = {
    "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
    "detail": "Group with id group-404 not found.",
    "status": "404",
}


@pytest.mark.parametrize(
    ("api", "status", "body", "dropped_keys"),
    [
        (
            "metastores",
            404,
            {"error_code": "METASTORE_DOES_NOT_EXIST", "message": "Metastore 'ms-404' does not exist."},
            ("metastore_id", "metastore_name", "ext_loc_url"),
        ),
        (
            "storage_credentials",
            404,
            {"error_code": "STORAGE_CREDENTIAL_DOES_NOT_EXIST", "message": "Storage Credential does not exist."},
            ("storage_credential_name", "storage_credential_id"),
        ),
        (
            "workspaces",
            404,
            {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "Workspace 404 does not exist."},
            ("workspace_id", "workspace_name", "workspace_host"),
        ),
        ("groups", 404, _SCIM_GROUP_NOT_FOUND, ("admin_group_id", "admin_group_name")),
    ],
)
def test_already_deleted_databricks_resource_is_recognised_as_gone(monkeypatch, api, status, body, dropped_keys):
    state = {
        key: value
        for key, value in _FULL_AWS_TEARDOWN_STATE.items()
        if key not in ("iam_role_name", "iam_role_arn", "bucket_name", "bucket_created", "ext_loc_prefix")
    }
    error = _sdk_error(status, body)
    assert isinstance(error, NotFound)
    account_client = _TeardownAccountClient()
    setattr(account_client, api, _DeleteAPI(fail=True, error=error))
    _saved, cleared = _run_teardown(monkeypatch, state, account_client, _TeardownProvider())

    provision_test_env.cmd_teardown()

    assert getattr(account_client, api).calls, api
    assert cleared == [True]
    for key in dropped_keys:
        assert key not in state


def _run_azure_teardown_storage(monkeypatch, connector_error, storage_error):
    import azure.identity
    import azure.mgmt.databricks
    import azure.mgmt.storage
    from scripts.cloud_providers import azure_provider

    def _raiser(error):
        def _call(*_args, **_kwargs):
            raise error
        return _call

    db_client = SimpleNamespace(access_connectors=SimpleNamespace(begin_delete=_raiser(connector_error)))
    storage_client = SimpleNamespace(storage_accounts=SimpleNamespace(delete=_raiser(storage_error)))
    monkeypatch.setattr(azure_provider, "_ensure_azure_deps", lambda: None)
    monkeypatch.setattr(azure.identity, "DefaultAzureCredential", lambda: object())
    monkeypatch.setattr(azure.mgmt.databricks, "AzureDatabricksManagementClient", lambda *_a: db_client)
    monkeypatch.setattr(azure.mgmt.storage, "StorageManagementClient", lambda *_a: storage_client)
    state = {
        "azure_resource_group": "rg-404",
        "azure_access_connector_name": "ac-run404",
        "azure_access_connector_id": "/subscriptions/404/ac",
        "azure_storage_account_name": "sarun404",
        "azure_container_name": "c",
    }
    failures = azure_provider.AzureProvider().teardown_storage({"AZURE_SUBSCRIPTION_ID": "sub"}, state)
    return failures, state


def test_azure_teardown_storage_drops_records_for_typed_not_found(monkeypatch):
    from azure.core.exceptions import ResourceNotFoundError

    failures, state = _run_azure_teardown_storage(
        monkeypatch, ResourceNotFoundError("gone"), ResourceNotFoundError("gone")
    )

    assert failures == []
    assert state == {}


def test_azure_teardown_storage_keeps_records_for_forbidden_mentioning_404(monkeypatch):
    from azure.core.exceptions import HttpResponseError

    forbidden = HttpResponseError("AuthorizationFailed on /subscriptions/404/ac: ResourceNotFound 404")
    forbidden.status_code = 403
    failures, state = _run_azure_teardown_storage(monkeypatch, forbidden, forbidden)

    assert len(failures) == 2
    assert state["azure_access_connector_name"] == "ac-run404"
    assert state["azure_storage_account_name"] == "sarun404"
    assert state["azure_resource_group"] == "rg-404"


def test_teardown_calls_provider_workspace_delete_when_only_name_is_recorded(monkeypatch):
    state = {
        "cloud_provider": "azure",
        "workspace_name": "ws-by-name",
        "account_id": "account",
        "sp_client_id": "client",
    }
    calls = []

    class _AzureLikeProvider(_TeardownProvider):
        account_host = "https://accounts.azuredatabricks.net"

        def teardown_workspace(self, _cfg, current_state):
            calls.append(current_state["workspace_name"])

    _saved, cleared = _run_teardown(
        monkeypatch,
        state,
        _TeardownAccountClient(),
        _AzureLikeProvider(),
    )

    provision_test_env.cmd_teardown()

    assert calls == ["ws-by-name"]
    assert cleared == [True]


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


def test_workspace_rest_create_saves_workspace_id_before_polling(monkeypatch):
    state = {"workspace_name": "ws"}
    snapshots = []
    monkeypatch.setattr(provision_test_env, "_oauth_token", lambda *args: "token")
    monkeypatch.setattr(
        provision_test_env,
        "_account_post",
        lambda *args: {"workspace_id": 987},
    )
    monkeypatch.setattr(
        provision_test_env,
        "_account_get",
        lambda *args: {"workspace_status": "RUNNING", "deployment_name": "dbc-987"},
    )
    monkeypatch.setattr(provision_test_env.time, "sleep", lambda _seconds: None)

    ws_id, ws_host = provision_test_env._create_serverless_workspace_rest(
        "account",
        "client",
        "secret",
        "ws",
        "us-east-1",
        state=state,
        save_state=lambda current: snapshots.append(dict(current)),
    )

    assert ws_id == 987
    assert ws_host == "https://dbc-987.cloud.databricks.com"
    assert snapshots[0]["workspace_id"] == 987
    assert snapshots[0]["workspace_name"] == "ws"


def test_metastore_create_failure_saves_cleanup_progress(monkeypatch, tmp_path):
    from scripts.cloud_providers.base import StorageResult

    saved = []
    monkeypatch.setattr(provision_test_env, "STATE_FILE", tmp_path / ".test_env_state.aws.json")
    monkeypatch.setattr(provision_test_env.uuid, "uuid4", lambda: SimpleNamespace(hex="abcdef123456"))
    monkeypatch.setattr(provision_test_env, "_save_state", lambda current: saved.append(dict(current)))
    monkeypatch.setattr(provision_test_env, "_load_state", lambda: None)

    class _Provider:
        account_host = "https://accounts.cloud.databricks.com"

        def validate_config(self, _cfg):
            pass

        def get_region(self, _cfg):
            return "us-east-1"

        def setup_storage(self, _cfg, _run_id, _region, _account_id, state=None, save_state=None):
            state["bucket_name"] = "bucket"
            save_state(state)
            return StorageResult(storage_url="s3://bucket/prefix", credential_name="cred")

        def storage_url_for_ext_location(self, storage_result, _run_id):
            return storage_result.storage_url

        def state_extras(self, _storage_result):
            return {}

        def workspace_create_kwargs(self, _region):
            return {}

        def create_workspace(self, _cfg, _ws_name, _region, _account_client):
            return 123, "https://ws"

        def teardown_workspace(self, _cfg, _state):
            pass

        def teardown_storage(self, _cfg, state):
            state.pop("bucket_name", None)
            return []

    class _Groups:
        def create(self, **_kwargs):
            return SimpleNamespace(id="group-id", members=[])

        def delete(self, id):
            assert id == "group-id"

    class _Metastores:
        def create(self, **_kwargs):
            raise RuntimeError("metastore limit")

    class _Account:
        service_principals = SimpleNamespace(list=lambda **_kwargs: [])
        groups = _Groups()
        metastores = _Metastores()

    import databricks.sdk

    monkeypatch.setattr(provision_test_env, "_get_cloud_provider", lambda _cfg: _Provider())
    monkeypatch.setattr(databricks.sdk, "AccountClient", lambda **_kwargs: _Account())

    with pytest.raises(RuntimeError, match="metastore limit"):
        provision_test_env.cmd_provision(
            {
                "CLOUD_PROVIDER": "aws",
                "DATABRICKS_ACCOUNT_ID": "account",
                "DATABRICKS_CLIENT_ID": "client",
                "DATABRICKS_CLIENT_SECRET": "secret",
                "DATABRICKS_AWS_REGION": "us-east-1",
            },
            env_file=tmp_path / "account.env",
        )

    assert any(snapshot.get("bucket_name") == "bucket" for snapshot in saved)
    assert any("bucket_name" not in snapshot for snapshot in saved)
    assert any(snapshot.get("workspace_id") == 123 for snapshot in saved)
    assert any("workspace_id" not in snapshot for snapshot in saved)
    assert any(snapshot.get("admin_group_id") == "group-id" for snapshot in saved)
    assert any("admin_group_id" not in snapshot for snapshot in saved)
