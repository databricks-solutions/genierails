"""Unit tests for the shared, target-aware not-found classifier used by teardown."""
import io
import json
import urllib.error

import pytest
import requests
from azure.core.exceptions import (
    ClientAuthenticationError,
    HttpResponseError,
    ResourceExistsError,
    ResourceNotFoundError,
    map_error,
)
from azure.core.pipeline.transport import RequestsTransportResponse
from azure.core.rest import HttpRequest
from azure.mgmt.core.exceptions import ARMErrorFormat
from botocore.exceptions import ClientError
from databricks.sdk.errors import DatabricksError, NotFound, PermissionDenied
from databricks.sdk.errors.parser import _Parser

from scripts.not_found import TARGETS, is_not_found_error


def aws_error(code, status=404, message="msg"):
    return ClientError(
        {"Error": {"Code": code, "Message": message}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "DeleteThing",
    )


def sdk_error(status, body, url="https://accounts.cloud.databricks.com/api/2.0/accounts/a/x"):
    """A real databricks-sdk error, built by the SDK's own response parser."""
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    response.headers["Content-Type"] = "application/json"
    response.url = url
    response.request = requests.Request("DELETE", url).prepare()
    return _Parser().get_api_error(response)


def dbx(status, code, message="m"):
    return sdk_error(status, {"error_code": code, "message": message})


def azure_error(status, code):
    """A real azure-core error, raised the way azure-mgmt clients raise them."""
    raw = requests.Response()
    raw.status_code = status
    raw.reason = "reason"
    raw._content = json.dumps({"error": {"code": code, "message": "m"}}).encode()
    raw.headers["Content-Type"] = "application/json"
    response = RequestsTransportResponse(HttpRequest("DELETE", "https://management.azure.com/x"), raw)
    try:
        map_error(
            status_code=status,
            response=response,
            error_map={401: ClientAuthenticationError, 404: ResourceNotFoundError, 409: ResourceExistsError},
        )
        raise HttpResponseError(response=response, error_format=ARMErrorFormat)
    except HttpResponseError as exc:
        return exc


def arm_http_error(status, code):
    body = json.dumps({"error": {"code": code, "message": "m"}}).encode()
    return urllib.error.HTTPError("https://management.azure.com/x", status, "reason", {}, io.BytesIO(body))


SCIM_GROUP_404 = {
    "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
    "detail": "Group with id 1 not found.",
    "status": "404",
}


def test_unknown_target_is_rejected():
    with pytest.raises(KeyError):
        is_not_found_error(NotFound("x"), target="anything")


def test_target_is_required():
    with pytest.raises(TypeError):
        is_not_found_error(NotFound("x"))  # noqa


# ── true target-not-found is recognised ──────────────────────────────────────
@pytest.mark.parametrize(
    ("target", "error"),
    [
        ("aws_iam_role", aws_error("NoSuchEntity", 404)),
        ("aws_s3_bucket", aws_error("NoSuchBucket", 404)),
        ("databricks_metastore", dbx(404, "METASTORE_DOES_NOT_EXIST")),
        ("databricks_metastore", dbx(400, "METASTORE_DOES_NOT_EXIST")),
        ("databricks_metastore", dbx(404, "RESOURCE_DOES_NOT_EXIST")),
        ("databricks_storage_credential", dbx(404, "STORAGE_CREDENTIAL_DOES_NOT_EXIST")),
        ("databricks_workspace", dbx(404, "RESOURCE_DOES_NOT_EXIST")),
        ("databricks_workspace", dbx(400, "RESOURCE_DOES_NOT_EXIST")),
        ("databricks_workspace", dbx(404, "WORKSPACE_DOES_NOT_EXIST")),
        ("databricks_workspace", arm_http_error(404, "ResourceNotFound")),
        ("databricks_group", sdk_error(404, SCIM_GROUP_404)),
        ("databricks_group", dbx(404, "NOT_FOUND")),
        ("databricks_budget_policy_account_get", dbx(404, "RESOURCE_DOES_NOT_EXIST")),
        ("databricks_budget_policy_account_get", dbx(404, "BUDGET_POLICY_DOES_NOT_EXIST")),
        ("azure_access_connector", azure_error(404, "ResourceNotFound")),
        ("azure_storage_account", azure_error(404, "ResourceNotFound")),
        ("azure_storage_account", azure_error(404, "StorageAccountNotFound")),
    ],
)
def test_true_target_not_found_is_recognised(target, error):
    assert is_not_found_error(error, target=target) is True


# ── a missing PARENT / CONTEXT is never the target being gone ────────────────
@pytest.mark.parametrize(
    ("target", "error"),
    [
        # Workspace context (X-Databricks-Org-Id) / metastore / catalog missing.
        ("databricks_metastore", dbx(404, "WORKSPACE_DOES_NOT_EXIST")),
        ("databricks_metastore", dbx(404, "CATALOG_DOES_NOT_EXIST")),
        ("databricks_storage_credential", dbx(404, "METASTORE_DOES_NOT_EXIST")),
        ("databricks_storage_credential", dbx(404, "WORKSPACE_DOES_NOT_EXIST")),
        # Parent in the path makes generic codes ambiguous for the credential.
        ("databricks_storage_credential", dbx(404, "RESOURCE_DOES_NOT_EXIST")),
        ("databricks_storage_credential", NotFound("no code")),
        ("databricks_group", dbx(404, "WORKSPACE_DOES_NOT_EXIST")),
        ("databricks_workspace", dbx(404, "METASTORE_DOES_NOT_EXIST")),
        ("databricks_budget_policy_account_get", dbx(404, "WORKSPACE_DOES_NOT_EXIST")),
        # Azure resource group / subscription missing.
        ("azure_access_connector", azure_error(404, "ResourceGroupNotFound")),
        ("azure_access_connector", azure_error(404, "SubscriptionNotFound")),
        ("azure_storage_account", azure_error(404, "ResourceGroupNotFound")),
        ("databricks_workspace", arm_http_error(404, "ResourceGroupNotFound")),
        # Code-less azure 404: cannot tell which resource is missing.
        ("azure_access_connector", ResourceNotFoundError("gone")),
        # AWS: a code naming another resource type.
        ("aws_iam_role", aws_error("NoSuchBucket", 404)),
        ("aws_s3_bucket", aws_error("NoSuchEntity", 404)),
        ("aws_s3_bucket", aws_error("404", 404)),
    ],
)
def test_missing_parent_or_other_resource_is_not_target_not_found(target, error):
    assert is_not_found_error(error, target=target) is False


# ── message wording is never consulted ───────────────────────────────────────
@pytest.mark.parametrize("target", sorted(TARGETS))
@pytest.mark.parametrize(
    "error",
    [
        aws_error("AccessDenied", 403, "arn:aws:sts::123404567890 NoSuchEntity not found 404"),
        PermissionDenied("principal not found in run 404; RESOURCE_DOES_NOT_EXIST"),
        dbx(403, "PERMISSION_DENIED", "run 404 resource not found"),
        DatabricksError("Workspace 404 does not exist", error_code="INTERNAL_ERROR"),
        azure_error(403, "AuthorizationFailed"),
        arm_http_error(403, "ResourceNotFound"),
        RuntimeError("404 NoSuchEntity RESOURCE_DOES_NOT_EXIST not found"),
    ],
)
def test_non_not_found_errors_mentioning_404_are_never_not_found(target, error):
    assert is_not_found_error(error, target=target) is False


def test_arm_http_error_body_is_readable_twice():
    error = arm_http_error(404, "ResourceNotFound")
    assert is_not_found_error(error, target="databricks_workspace") is True
    assert is_not_found_error(error, target="databricks_workspace") is True


def test_aws_and_azure_providers_share_one_helper():
    from scripts import provision_test_env
    from scripts.cloud_providers import aws_provider, azure_provider

    assert aws_provider._is_not_found_error is is_not_found_error
    assert azure_provider._is_not_found_error is is_not_found_error
    assert provision_test_env._is_not_found_error is is_not_found_error
