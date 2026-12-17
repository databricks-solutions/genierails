"""Shared "already deleted" classification for teardown paths.

Teardown uses :func:`is_not_found_error` to decide whether a recorded resource
may be dropped from the state record after a delete call raised.  Only the
error's TYPE or structured CODE / HTTP status is consulted — never the message
text.  Permission failures routinely mention account IDs, run IDs or principal
names that contain "404" or "not found"; treating those as already-deleted
would drop the resource from the record and leak it.
"""
from __future__ import annotations

from typing import Any

# botocore ClientError ``Error.Code`` values that mean the target is gone.
_AWS_NOT_FOUND_CODES = frozenset({
    "404",
    "NotFound",
    "NoSuchBucket",
    "NoSuchEntity",
    "NoSuchKey",
})

# databricks-sdk ``error_code`` values that mean the target is gone.
_DATABRICKS_NOT_FOUND_CODES = frozenset({"NOT_FOUND", "RESOURCE_DOES_NOT_EXIST"})


def _status_from_response_metadata(response: Any) -> int | None:
    if not isinstance(response, dict):
        return None
    metadata = response.get("ResponseMetadata")
    if not isinstance(metadata, dict):
        return None
    status = metadata.get("HTTPStatusCode")
    return status if isinstance(status, int) else None


def _is_aws_not_found(exc: Exception) -> bool | None:
    """True/False for botocore ClientError; None when not a ClientError."""
    try:
        from botocore.exceptions import ClientError
    except ImportError:  # pragma: no cover - botocore is a hard dep on AWS
        return None
    if not isinstance(exc, ClientError):
        return None
    response = getattr(exc, "response", None)
    if _status_from_response_metadata(response) == 404:
        return True
    error = response.get("Error") if isinstance(response, dict) else None
    code = str(error.get("Code", "")) if isinstance(error, dict) else ""
    return code in _AWS_NOT_FOUND_CODES


def _is_databricks_not_found(exc: Exception) -> bool | None:
    """True/False for databricks-sdk errors; None when not a DatabricksError."""
    try:
        from databricks.sdk.errors import DatabricksError, NotFound
    except ImportError:  # pragma: no cover - databricks-sdk is a hard dep
        return None
    if isinstance(exc, NotFound):  # includes ResourceDoesNotExist
        return True
    if not isinstance(exc, DatabricksError):
        return None
    code = str(getattr(exc, "error_code", "") or "")
    # Typed codes like METASTORE_DOES_NOT_EXIST / STORAGE_CREDENTIAL_DOES_NOT_EXIST.
    return code in _DATABRICKS_NOT_FOUND_CODES or code.endswith("_DOES_NOT_EXIST")


def _is_azure_not_found(exc: Exception) -> bool | None:
    """True/False for azure-core HTTP errors; None when not an azure error."""
    try:
        from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
    except ImportError:
        return None
    if isinstance(exc, ResourceNotFoundError):
        return True
    if isinstance(exc, HttpResponseError):
        return getattr(exc, "status_code", None) == 404
    return None


def _is_urllib_not_found(exc: Exception) -> bool | None:
    from urllib.error import HTTPError

    if isinstance(exc, HTTPError):
        return exc.code == 404
    return None


def is_not_found_error(exc: BaseException) -> bool:
    """Return True only when *exc* is a typed / code-level not-found error.

    Recognised:
      * botocore ``ClientError`` with ``Error.Code`` in NoSuchEntity /
        NoSuchBucket / NoSuchKey / NotFound / 404, or HTTP 404 in
        ``ResponseMetadata``;
      * databricks-sdk ``NotFound`` / ``ResourceDoesNotExist`` (what the SDK
        raises for any HTTP 404) and ``DatabricksError`` whose ``error_code``
        is RESOURCE_DOES_NOT_EXIST / NOT_FOUND / ``*_DOES_NOT_EXIST``;
      * azure-core ``ResourceNotFoundError`` or ``HttpResponseError`` with
        status 404;
      * ``urllib.error.HTTPError`` with code 404 (Azure ARM REST calls).

    The message text is never inspected.
    """
    if not isinstance(exc, Exception):
        return False
    for check in (
        _is_aws_not_found,
        _is_databricks_not_found,
        _is_azure_not_found,
        _is_urllib_not_found,
    ):
        verdict = check(exc)
        if verdict is not None:
            return verdict
    return False
