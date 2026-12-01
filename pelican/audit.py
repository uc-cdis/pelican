"""Send the export job's `export_data` audit event to audit-service."""

import base64
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import boto3
import requests
from botocore.config import Config

from pelican.config import logger

EXPORT_DATA_CATEGORY = "export_data"
PFB_EXPORT_TYPE = "pfb_export"
EXPORT_REQUEST_URL = "/job/dispatch"
PUSH_TYPES = frozenset({"api", "aws_sqs"})
DEFAULT_AUDIT_SERVICE_URL = "http://audit-service"
DESTINATION_PATTERN = re.compile(r"[a-z0-9_-]{1,64}")
AUDIT_CONNECT_TIMEOUT_SECONDS = 10
AUDIT_READ_TIMEOUT_SECONDS = 30
SQS_MAX_ATTEMPTS = 3
ERROR_DETAIL_MAX_CHARS = 500


class AuditServiceError(Exception):
    """audit-service rejected an audit event."""


@dataclass(frozen=True)
class AuditConfig:
    """
    Where the job sends audit events.

    Attributes:
        push_type (str): `api` to POST to audit-service, or `aws_sqs` to send to
            the queue that audit-service reads.
        service_url (str): Base URL of audit-service, for `api`.
        sqs_url (str | None): URL of the audit queue, required for `aws_sqs`.
        sqs_region (str | None): AWS region of the queue, required for `aws_sqs`.
    """

    push_type: str
    service_url: str = DEFAULT_AUDIT_SERVICE_URL
    sqs_url: str | None = None
    sqs_region: str | None = None

    def __post_init__(self) -> None:
        """Reject settings that would lose every event."""
        if self.push_type not in PUSH_TYPES:
            raise ValueError(
                f"AUDIT_PUSH_TYPE must be one of {sorted(PUSH_TYPES)}, "
                f"got {self.push_type!r}"
            )
        if self.push_type == "aws_sqs" and not (self.sqs_url and self.sqs_region):
            raise ValueError(
                "AUDIT_PUSH_TYPE aws_sqs requires AUDIT_SQS_URL and AUDIT_SQS_REGION"
            )


class AuditClient:
    """Sends audit events to audit-service, over its API or through SQS."""

    def __init__(
        self,
        config: AuditConfig,
        session: requests.Session | None = None,
        sqs_client: Any | None = None,
    ) -> None:
        """
        Create a client for `config`.

        Args:
            config (AuditConfig): Where to send events.
            session (requests.Session | None): Session for `api`. Defaults to a
                new session.
            sqs_client (Any | None): boto3 SQS client for `aws_sqs`. Defaults to
                a client with the default AWS credential chain, which reads the
                pod's IRSA role or the standard AWS environment variables.
        """
        self.config = config
        self.session = session or requests.Session()
        if sqs_client is None and config.push_type == "aws_sqs":
            sqs_client = boto3.client(
                "sqs",
                region_name=config.sqs_region,
                config=Config(
                    connect_timeout=AUDIT_CONNECT_TIMEOUT_SECONDS,
                    read_timeout=AUDIT_READ_TIMEOUT_SECONDS,
                    retries={"max_attempts": SQS_MAX_ATTEMPTS},
                ),
            )
        self.sqs_client = sqs_client

    def send(self, category: str, event: Mapping[str, Any]) -> None:
        """
        Send one audit event.

        For `aws_sqs`, the message is the event plus its `category`, which is the
        format audit-service reads from the queue.

        Args:
            category (str): audit-service category, for example `export_data`.
            event (Mapping[str, Any]): The event body.

        Raises:
            AuditServiceError: If audit-service rejects the event over the API.
            requests.RequestException: If audit-service cannot be reached.
            botocore.exceptions.BotoCoreError: If SQS cannot be reached.
            botocore.exceptions.ClientError: If SQS rejects the message.
        """
        if self.config.push_type == "api":
            response = self.session.post(
                f"{self.config.service_url}/log/{category}",
                json=dict(event),
                timeout=(AUDIT_CONNECT_TIMEOUT_SECONDS, AUDIT_READ_TIMEOUT_SECONDS),
            )
            if response.status_code != 201:
                raise AuditServiceError(
                    f"audit-service returned status {response.status_code} for "
                    f"'{category}': {response.text[:ERROR_DETAIL_MAX_CHARS]}"
                )
        else:
            self.sqs_client.send_message(
                QueueUrl=self.config.sqs_url,
                MessageBody=json.dumps({**event, "category": category}),
            )


def load_audit_config(environ: Mapping[str, str]) -> AuditConfig | None:
    """
    Read the audit settings from the job's environment.

    Env vars set in the Sower job config:
        ENABLE_AUDIT_LOGS: `true` or `false` (default `false`).
        AUDIT_PUSH_TYPE: `api` or `aws_sqs`. Required when audit is on.
        AUDIT_SERVICE_URL: For `api`. Default `http://audit-service`.
        AUDIT_SQS_URL, AUDIT_SQS_REGION: Required for `aws_sqs`.

    Args:
        environ (Mapping[str, str]): The process environment.

    Returns:
        AuditConfig | None: The settings, or None if audit events are off.

    Raises:
        ValueError: If `ENABLE_AUDIT_LOGS` is not `true` or `false`, or if the
            push settings are missing or invalid.
    """
    enabled = environ.get("ENABLE_AUDIT_LOGS", "false").strip().lower()
    if enabled not in ("true", "false"):
        raise ValueError(f"ENABLE_AUDIT_LOGS must be true or false, got {enabled!r}")
    if enabled == "false":
        return None

    return AuditConfig(
        push_type=environ.get("AUDIT_PUSH_TYPE", ""),
        service_url=environ.get("AUDIT_SERVICE_URL", DEFAULT_AUDIT_SERVICE_URL).rstrip(
            "/"
        ),
        sqs_url=environ.get("AUDIT_SQS_URL") or None,
        sqs_region=environ.get("AUDIT_SQS_REGION") or None,
    )


def log_export(
    client: AuditClient,
    access_token: str,
    input_data: Mapping[str, Any],
    get_resource_paths: Callable[[], Sequence[str]],
    additional_data: Mapping[str, Any],
) -> bool:
    """
    Send the `export_data` event for a successful export.

    An audit failure must not fail an export that succeeded, so every error is
    logged and the event is dropped.

    Args:
        client (AuditClient): Client to send the event.
        access_token (str): The dispatcher's access token.
        input_data (Mapping[str, Any]): The dispatch `input`.
        get_resource_paths (Callable[[], Sequence[str]]): Returns the authz paths
            of every exported record. Called inside the error handling, so a
            failed lookup drops the event instead of failing the export.
        additional_data (Mapping[str, Any]): Export details for the event's
            `additional_data`. Must not hold credentials such as presigned URLs.

    Returns:
        bool: True if the event was sent.
    """
    try:
        event = build_export_event(
            access_token,
            get_resource_paths(),
            parse_destination(input_data),
            additional_data,
        )
        client.send(EXPORT_DATA_CATEGORY, event)
    except Exception:
        logger.exception(
            "Unable to send the export_data audit event. The export succeeded."
        )
        return False

    logger.info("Sent the export_data audit event")
    return True


def build_export_event(
    access_token: str,
    resource_paths: Sequence[str],
    destination: str | None,
    additional_data: Mapping[str, Any],
) -> dict[str, Any]:
    """
    Build the body of the `export_data` event for a successful PFB export.

    Args:
        access_token (str): The dispatcher's access token.
        resource_paths (Sequence[str]): The authz paths of the exported records.
        destination (str | None): Where the export goes, for example `terra`.
        additional_data (Mapping[str, Any]): Export details.

    Returns:
        dict[str, Any]: The event body.

    Raises:
        ValueError: If a resource path is not a string, or the token has no
            usable identity from `identity_from_token`.
    """
    if not all(isinstance(path, str) for path in resource_paths):
        # TODO: We could remove this if audit-service rejects non-string paths.
        # audit-service currently accepts them and fails the insert.
        raise ValueError("Every resource path must be a string")

    username, sub = identity_from_token(access_token)
    event = {
        "request_url": EXPORT_REQUEST_URL,
        "status_code": 200,
        "username": username,
        "type": PFB_EXPORT_TYPE,
        "additional_data": dict(additional_data),
    }
    if sub is not None:
        event["sub"] = sub
    paths = sorted(set(resource_paths))
    if paths:
        event["resource_paths"] = paths
    if destination is not None:
        event["destination"] = destination
    return event


def identity_from_token(access_token: str) -> tuple[str, int | None]:
    """
    Read the dispatcher's identity from their access token.

    - User token gives `context.user.name` and `sub`.
    - Supports a client token has which `azp` as the username.

    Args:
        access_token (str): The dispatcher's access token.

    Returns:
        tuple[str, int | None]: The username, and the `sub` as an integer or
            None for a client token.

    Raises:
        ValueError: If the token is not a JWT, its `sub` is not an integer, or it
            has neither a username nor a client id.
    """
    claims = _decode_claims(access_token)
    if "sub" in claims:
        username = _user_name(claims)
        sub = _parse_sub(claims["sub"])
    else:
        username = claims.get("azp")
        sub = None

    if not isinstance(username, str) or not username:
        raise ValueError("The access token has no username or client id")
    return username, sub


def parse_destination(input_data: Mapping[str, Any]) -> str | None:
    """
    Read the export destination from the dispatch input.

    Portal exports should set `destination` in the dispatch input, otherwise the
    event has no destination. Anyone who can dispatch the job can send any
    input, so the value is kept only if it matches `DESTINATION_PATTERN`.

    Args:
        input_data (Mapping[str, Any]): The dispatch `input`.

    Returns:
        str | None: The destination, or None if it is missing or invalid.
    """
    value = input_data.get("destination")
    if value is None:
        return None
    if isinstance(value, str) and DESTINATION_PATTERN.fullmatch(value):
        return value
    logger.warning(
        "Ignoring the export destination: it must match "
        f"{DESTINATION_PATTERN.pattern}"
    )
    return None


def _decode_claims(access_token: str) -> dict[str, Any]:
    """Decode a JWT's payload."""
    parts = access_token.split(".")
    if len(parts) != 3:
        raise ValueError("The access token is not a JWT")
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload))
    if not isinstance(claims, dict):
        raise ValueError("The access token's payload is not a JSON object")
    return claims


def _user_name(claims: Mapping[str, Any]) -> Any:
    """Return `context.user.name` from user token claims, or None."""
    context = claims.get("context")
    user = context.get("user") if isinstance(context, dict) else None
    return user.get("name") if isinstance(user, dict) else None


def _parse_sub(value: Any) -> int:
    """Convert a Fence `sub` claim, a string of digits, to an integer."""
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return int(value)
    raise ValueError("The access token's sub is not an integer")
