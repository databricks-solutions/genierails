"""Target-aware "already deleted" classification for teardown paths.

Teardown uses :func:`is_not_found_error` to decide whether a recorded resource
may be dropped from the state record after its delete call raised.  Two rules:

1. Only the error's TYPE and structured CODE are consulted — never the message
   text.  Permission failures routinely mention account IDs, run IDs or
   principal names that contain "404" or "not found".

2. The code must prove that the TARGET is gone, not some parent or context
   resource.  A delete scoped to a workspace (``X-Databricks-Org-Id``), a
   metastore, a resource group, etc. can fail with "<parent> does not exist"
   while the target still exists; dropping the record then leaks the target
   and makes retry impossible.  So every caller names its target, and each
   target lists exactly the codes that identify *that* resource as missing.
   There is no ``*_DOES_NOT_EXIST`` wildcard: a code naming any other resource
   (WORKSPACE_DOES_NOT_EXIST for a metastore delete, ResourceGroupNotFound for
   an Azure resource, NoSuchBucket for a prefix, ...) is NOT not-found.

Generic codes (RESOURCE_DOES_NOT_EXIST, NOT_FOUND, a code-less HTTP 404) are
accepted only for targets whose delete call is addressed by the target's own ID
directly under the account, with no parent or context resource that could be
the missing thing (``generic_ok``).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

_DATABRICKS_GENERIC_CODES = frozenset({"RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"})


@dataclass(frozen=True)
class _Target:
    # botocore ClientError Error.Code values naming this target.
    aws_codes: frozenset = field(default_factory=frozenset)
    # databricks-sdk error_code values naming this target.
    databricks_codes: frozenset = field(default_factory=frozenset)
    # Azure ARM error.code values naming this target.
    azure_codes: frozenset = field(default_factory=frozenset)
    # Accept generic Databricks not-found (RESOURCE_DOES_NOT_EXIST, NOT_FOUND,
    # code-less NotFound) — only safe when the call has no parent/context.
    generic_ok: bool = False


TARGETS: dict[str, _Target] = {
    # iam.delete_role(RoleName=...) — the role is the only entity addressed.
    # (_delete_iam_role swallows NoSuchEntity for child inline policies itself.)
    "aws_iam_role": _Target(aws_codes=frozenset({"NoSuchEntity"})),
    # list_object_versions/delete_bucket(Bucket=...) — the bucket itself.
    "aws_s3_bucket": _Target(aws_codes=frozenset({"NoSuchBucket"})),
    # NOTE: there is deliberately no "aws_s3_prefix" target.  An empty prefix
    # already deletes successfully; NoSuchBucket names the parent bucket.
    #
    # /accounts/{a}/metastores/{id} — account-level, target ID only.
    "databricks_metastore": _Target(
        databricks_codes=frozenset({"METASTORE_DOES_NOT_EXIST"}), generic_ok=True,
    ),
    # /accounts/{a}/metastores/{ms}/storage-credentials/{name} — parent
    # metastore in the path, so generic codes are ambiguous.
    "databricks_storage_credential": _Target(
        databricks_codes=frozenset({"STORAGE_CREDENTIAL_DOES_NOT_EXIST"}),
    ),
    # /accounts/{a}/scim/v2/Groups/{id} — account-level SCIM, target ID only.
    "databricks_group": _Target(
        databricks_codes=frozenset({"GROUP_DOES_NOT_EXIST", "SCIM_404"}), generic_ok=True,
    ),
    # /accounts/{a}/workspaces/{id} (AWS) or the ARM workspace resource (Azure).
    "databricks_workspace": _Target(
        databricks_codes=frozenset({"WORKSPACE_DOES_NOT_EXIST"}),
        azure_codes=frozenset({"ResourceNotFound"}),
        generic_ok=True,
    ),
    # Only for the confirmation GET /accounts/{a}/budget-policies/{id} sent
    # WITHOUT a workspace context header.  The DELETE (which needs the
    # X-Databricks-Org-Id context) must never be classified with this target.
    "databricks_budget_policy_account_get": _Target(
        databricks_codes=frozenset({"BUDGET_POLICY_DOES_NOT_EXIST"}), generic_ok=True,
    ),
    # Azure ARM resources inside a resource group: ResourceGroupNotFound /
    # SubscriptionNotFound name the parent and are rejected.
    "azure_access_connector": _Target(azure_codes=frozenset({"ResourceNotFound"})),
    "azure_storage_account": _Target(
        azure_codes=frozenset({"ResourceNotFound", "StorageAccountNotFound"}),
    ),
}


def _aws_verdict(exc: Exception, target: _Target) -> bool | None:
    try:
        from botocore.exceptions import ClientError
    except ImportError:  # pragma: no cover
        return None
    if not isinstance(exc, ClientError):
        return None
    response = getattr(exc, "response", None)
    error = response.get("Error") if isinstance(response, dict) else None
    code = str(error.get("Code", "")) if isinstance(error, dict) else ""
    return code in target.aws_codes


def _databricks_verdict(exc: Exception, target: _Target) -> bool | None:
    try:
        from databricks.sdk.errors import DatabricksError, NotFound
    except ImportError:  # pragma: no cover
        return None
    if not isinstance(exc, DatabricksError):
        return None
    code = str(getattr(exc, "error_code", "") or "")
    if code in target.databricks_codes:
        return True
    if not target.generic_ok:
        return False
    if code in _DATABRICKS_GENERIC_CODES:
        return True
    # A code-less HTTP 404 (NotFound with no error_code) on a parentless call.
    return isinstance(exc, NotFound) and not code


def _azure_core_code(exc: Exception) -> str:
    error = getattr(exc, "error", None)
    return str(getattr(error, "code", "") or "")


def _azure_verdict(exc: Exception, target: _Target) -> bool | None:
    try:
        from azure.core.exceptions import HttpResponseError
    except ImportError:
        return None
    if not isinstance(exc, HttpResponseError):
        return None
    # ResourceNotFoundError alone only means HTTP 404; the ARM code says WHICH
    # resource (target vs resource group / subscription) is missing.
    return getattr(exc, "status_code", None) == 404 and _azure_core_code(exc) in target.azure_codes


def arm_error_code(exc: Exception) -> str:
    """ARM ``error.code`` from a ``urllib.error.HTTPError`` body ('' if none).

    The body is read once and cached on the exception so callers can inspect
    it more than once.
    """
    body = getattr(exc, "_genierails_body", None)
    if body is None:
        try:
            body = exc.read() or b""  # type: ignore[attr-defined]
        except Exception:
            body = b""
        try:
            exc._genierails_body = body  # type: ignore[attr-defined]
        except Exception:
            pass
    try:
        payload: Any = json.loads(body.decode("utf-8", "replace") if isinstance(body, bytes) else body)
    except Exception:
        return ""
    error = payload.get("error") if isinstance(payload, dict) else None
    return str(error.get("code", "") or "") if isinstance(error, dict) else ""


def _urllib_verdict(exc: Exception, target: _Target) -> bool | None:
    from urllib.error import HTTPError

    if not isinstance(exc, HTTPError):
        return None
    return exc.code == 404 and arm_error_code(exc) in target.azure_codes


def is_not_found_error(exc: BaseException, *, target: str) -> bool:
    """Return True only when *exc* proves the named *target* resource is gone.

    *target* must be a key of :data:`TARGETS`; an unknown target raises
    ``KeyError`` so a new caller cannot silently get permissive matching.
    The message text is never inspected.
    """
    spec = TARGETS[target]
    if not isinstance(exc, Exception):
        return False
    for check in (_aws_verdict, _databricks_verdict, _azure_verdict, _urllib_verdict):
        verdict = check(exc, spec)
        if verdict is not None:
            return verdict
    return False
