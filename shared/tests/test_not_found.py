"""Unit tests for the shared typed not-found classifier used by teardown."""
import json
import urllib.error

import pytest
import requests
from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
from botocore.exceptions import ClientError
from databricks.sdk.errors import (
    DatabricksError,
    NotFound,
    PermissionDenied,
    ResourceDoesNotExist,
)
from databricks.sdk.errors.parser import _Parser

from scripts.not_found import is_not_found_error


def _client_error(code, status, message="msg"):
    return ClientError(
        {"Error": {"Code": code, "Message": message}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "DeleteThing",
    )


def _sdk_error(status, body, url="https://accounts.cloud.databricks.com/api/2.0/accounts/a/x"):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    response.headers["Content-Type"] = "application/json"
    response.url = url
    response.request = requests.Request("DELETE", url).prepare()
    return _Parser().get_api_error(response)


@pytest.mark.parametrize(
    ("code", "status"),
    [("NoSuchEntity", 404), ("NoSuchEntity", 400), ("NoSuchBucket", 404), ("404", 404), ("NotFound", 404),
     ("SomethingElse", 404)],
)
def test_aws_client_error_not_found_codes(code, status):
    assert is_not_found_error(_client_error(code, status)) is True


@pytest.mark.parametrize(
    "message",
    [
        "User arn:aws:sts::123404567890:assumed-role/ci/x is not authorized",
        "role genie-test-uc-role-run404 NoSuchEntity not found 404",
    ],
)
def test_aws_access_denied_mentioning_404_is_not_not_found(message):
    assert is_not_found_error(_client_error("AccessDenied", 403, message)) is False


@pytest.mark.parametrize(
    ("status", "body"),
    [
        # metastore
        (404, {"error_code": "METASTORE_DOES_NOT_EXIST", "message": "Metastore 'm' does not exist."}),
        (400, {"error_code": "METASTORE_DOES_NOT_EXIST", "message": "Metastore 'm' does not exist."}),
        # storage credential
        (404, {"error_code": "STORAGE_CREDENTIAL_DOES_NOT_EXIST", "message": "Storage Credential 'c' does not exist."}),
        # workspace
        (404, {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "Workspace 123 does not exist."}),
        (400, {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "Workspace 123 does not exist."}),
        # group (SCIM error body)
        (404, {"schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"], "detail": "Group with id 1 not found.",
               "status": "404"}),
        (404, {"error_code": "NOT_FOUND", "message": "Policy p does not exist."}),
    ],
)
def test_real_databricks_not_found_errors_are_recognised(status, body):
    assert is_not_found_error(_sdk_error(status, body)) is True


def test_databricks_typed_not_found_classes():
    assert is_not_found_error(NotFound("gone")) is True
    assert is_not_found_error(ResourceDoesNotExist("gone")) is True
    assert is_not_found_error(DatabricksError("gone", error_code="RESOURCE_DOES_NOT_EXIST")) is True


@pytest.mark.parametrize(
    "error",
    [
        PermissionDenied("principal not found in run 404; RESOURCE_DOES_NOT_EXIST"),
        DatabricksError("Workspace 404 does not exist", error_code="INTERNAL_ERROR"),
    ],
)
def test_databricks_non_not_found_errors_with_404_text(error):
    assert is_not_found_error(error) is False


def test_databricks_parsed_permission_denied_with_404_text():
    error = _sdk_error(403, {"error_code": "PERMISSION_DENIED", "message": "run 404 resource not found"})
    assert isinstance(error, PermissionDenied)
    assert is_not_found_error(error) is False


def test_azure_errors():
    assert is_not_found_error(ResourceNotFoundError("gone")) is True
    forbidden = HttpResponseError("AuthorizationFailed for subscription 404-...: not found")
    forbidden.status_code = 403
    assert is_not_found_error(forbidden) is False
    missing = HttpResponseError("x")
    missing.status_code = 404
    assert is_not_found_error(missing) is True


def test_urllib_http_errors():
    assert is_not_found_error(urllib.error.HTTPError("u", 404, "Not Found", {}, None)) is True
    assert is_not_found_error(urllib.error.HTTPError("u", 403, "404 Not Found", {}, None)) is False


@pytest.mark.parametrize(
    "error",
    [RuntimeError("404"), RuntimeError("NoSuchEntity"), RuntimeError("RESOURCE_DOES_NOT_EXIST: not found"),
     KeyError("not found")],
)
def test_untyped_errors_are_never_not_found_regardless_of_text(error):
    assert is_not_found_error(error) is False


def test_aws_and_azure_providers_share_one_helper():
    from scripts import provision_test_env
    from scripts.cloud_providers import aws_provider, azure_provider

    assert aws_provider._is_not_found_error is is_not_found_error
    assert azure_provider._is_not_found_error is is_not_found_error
    assert provision_test_env._is_not_found_error is is_not_found_error
