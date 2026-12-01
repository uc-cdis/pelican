import base64
import json
from unittest.mock import Mock

import pytest
import requests

from pelican.audit import (
    AuditClient,
    AuditConfig,
    AuditServiceError,
    build_export_event,
    identity_from_token,
    load_audit_config,
    log_export,
    parse_destination,
)

API_CONFIG = AuditConfig(push_type="api", service_url="http://audit-service")
SQS_ENV = {
    "ENABLE_AUDIT_LOGS": "true",
    "AUDIT_PUSH_TYPE": "aws_sqs",
    "AUDIT_SQS_URL": "https://sqs.us-east-1.amazonaws.com/123456789012/audit",
    "AUDIT_SQS_REGION": "us-east-1",
}
SQS_CONFIG = AuditConfig(
    push_type="aws_sqs", sqs_url=SQS_ENV["AUDIT_SQS_URL"], sqs_region="us-east-1"
)
EXPORT_DETAILS = {"root_node": "subject", "access_format": "presigned_url"}


def make_token(claims: object) -> str:
    """Build an unsigned JWT with the given payload."""

    def encode(part: object) -> str:
        return base64.urlsafe_b64encode(json.dumps(part).encode()).rstrip(b"=").decode()

    return f"{encode({'alg': 'RS256', 'typ': 'JWT'})}.{encode(claims)}.signature"


USER_TOKEN = make_token(
    {
        "sub": "42",
        "azp": "portal-client",
        "context": {"user": {"name": "alice@example.org"}},
    }
)
CLIENT_TOKEN = make_token({"azp": "export-client"})


class FakeResponse:
    """A `requests` response with a status and a body."""

    def __init__(self, status_code: int, text: str = "") -> None:
        self.status_code = status_code
        self.text = text


class FakeSession:
    """Records POSTs as (url, json) and answers each with the same status, or raises."""

    def __init__(self, status_code: int = 201, error: Exception | None = None) -> None:
        self.status_code = status_code
        self.error = error
        self.posts = []

    def post(self, url: str, json: dict, timeout: tuple[int, int]) -> FakeResponse:
        self.posts.append((url, json))
        if self.error:
            raise self.error
        return FakeResponse(self.status_code, "detail")


@pytest.mark.parametrize(
    "environ, expected",
    [
        ({}, None),
        ({"ENABLE_AUDIT_LOGS": "false"}, None),
        ({"ENABLE_AUDIT_LOGS": " FALSE "}, None),
        ({"ENABLE_AUDIT_LOGS": "True", "AUDIT_PUSH_TYPE": "api"}, API_CONFIG),
        (
            {
                "ENABLE_AUDIT_LOGS": "true",
                "AUDIT_PUSH_TYPE": "api",
                "AUDIT_SERVICE_URL": "http://audit.local/",
            },
            AuditConfig(push_type="api", service_url="http://audit.local"),
        ),
        (SQS_ENV, SQS_CONFIG),
    ],
)
def test_config_loaded(environ, expected):
    """Valid settings give their config, or None when audit events are off."""
    assert load_audit_config(environ) == expected


@pytest.mark.parametrize(
    "environ",
    [
        {**SQS_ENV, "ENABLE_AUDIT_LOGS": "yes"},
        {"ENABLE_AUDIT_LOGS": "true"},
        {**SQS_ENV, "AUDIT_PUSH_TYPE": "http"},
        {**SQS_ENV, "AUDIT_SQS_URL": ""},
        {**SQS_ENV, "AUDIT_SQS_REGION": ""},
    ],
)
def test_invalid_config_rejected(environ):
    """Settings that would lose every event fail at startup."""
    with pytest.raises(ValueError):
        load_audit_config(environ)


@pytest.mark.parametrize(
    "token, expected",
    [(USER_TOKEN, ("alice@example.org", 42)), (CLIENT_TOKEN, ("export-client", None))],
)
def test_identity_from_token(token, expected):
    """A user token gives its username and sub, and a client token its client id."""
    assert identity_from_token(token) == expected


@pytest.mark.parametrize(
    "token",
    [
        "not-a-jwt",
        make_token(["not", "an", "object"]),
        make_token({"sub": "abc", "context": {"user": {"name": "alice@example.org"}}}),
        make_token({"sub": "42"}),
        make_token({"sub": "42", "context": "alice@example.org"}),
        make_token({"iss": "https://example.org/user"}),
    ],
)
def test_identity_from_invalid_token_rejected(token):
    """A token without a usable username and integer sub is rejected."""
    with pytest.raises(ValueError):
        identity_from_token(token)


@pytest.mark.parametrize(
    "destination", ["terra", "bdc_seven_bridges", "cgc-2", "a" * 64]
)
def test_valid_destination_kept(destination):
    """A destination made of lowercase letters, digits, - and _ is kept."""
    assert parse_destination({"destination": destination}) == destination


@pytest.mark.parametrize(
    "input_data",
    [
        {},
        {"destination": "Terra"},
        {"destination": ""},
        {"destination": "a" * 65},
        {"destination": "terra\n"},
        {"destination": "[out] https://example.org"},
        {"destination": 5},
        {"destination": ["terra"]},
    ],
)
def test_missing_or_invalid_destination_dropped(input_data):
    """A missing destination, or one outside the allowed pattern, gives None."""
    assert parse_destination(input_data) is None


@pytest.mark.parametrize(
    "token, paths, destination, expected",
    [
        (
            USER_TOKEN,
            ["/b", "/a", "/b"],
            "terra",
            {
                "username": "alice@example.org",
                "sub": 42,
                "resource_paths": ["/a", "/b"],
                "destination": "terra",
            },
        ),
        (CLIENT_TOKEN, [], None, {"username": "export-client"}),
    ],
)
def test_export_event(token, paths, destination, expected):
    """The event has sorted, distinct paths and leaves out empty fields."""
    assert build_export_event(token, paths, destination, EXPORT_DETAILS) == {
        "request_url": "/job/dispatch",
        "status_code": 200,
        "type": "pfb_export",
        "additional_data": EXPORT_DETAILS,
        **expected,
    }


def test_event_with_non_string_resource_path_rejected():
    """A non-string resource path is rejected before it reaches audit-service."""
    with pytest.raises(ValueError):
        build_export_event(USER_TOKEN, ["/a", 1], None, EXPORT_DETAILS)


def test_api_client_posts_event():
    """The api push type posts the event to the category's log endpoint."""
    session = FakeSession()
    AuditClient(API_CONFIG, session=session).send("export_data", {"type": "pfb_export"})
    assert session.posts == [
        ("http://audit-service/log/export_data", {"type": "pfb_export"})
    ]


@pytest.mark.parametrize("status_code", [200, 404, 422, 500])
def test_api_client_rejected_event_raises(status_code):
    """Any response other than 201 Created is an error."""
    client = AuditClient(API_CONFIG, session=FakeSession(status_code))
    with pytest.raises(AuditServiceError):
        client.send("export_data", {"type": "pfb_export"})


def test_sqs_client_sends_event_with_category():
    """The aws_sqs push type sends the event plus its category to the queue."""
    sqs = Mock()
    AuditClient(SQS_CONFIG, sqs_client=sqs).send("export_data", {"type": "pfb_export"})
    assert [
        (call.kwargs["QueueUrl"], json.loads(call.kwargs["MessageBody"]))
        for call in sqs.send_message.call_args_list
    ] == [(SQS_CONFIG.sqs_url, {"type": "pfb_export", "category": "export_data"})]


def test_sqs_client_uses_configured_region():
    """The default SQS client is created in the queue's region."""
    assert AuditClient(SQS_CONFIG).sqs_client.meta.region_name == "us-east-1"


def test_log_export_sends_event():
    """A successful export sends one event with its paths and destination."""
    session = FakeSession()
    sent = log_export(
        AuditClient(API_CONFIG, session=session),
        USER_TOKEN,
        {"filter": {}, "destination": "terra"},
        lambda: ["/programs/a/projects/x"],
        EXPORT_DETAILS,
    )
    assert sent
    assert [
        (event["resource_paths"], event["destination"]) for _, event in session.posts
    ] == [(["/programs/a/projects/x"], "terra")]


@pytest.mark.parametrize(
    "session, token, get_resource_paths",
    [
        (FakeSession(error=requests.ConnectionError()), USER_TOKEN, lambda: []),
        (FakeSession(500), USER_TOKEN, lambda: []),
        (FakeSession(), USER_TOKEN, Mock(side_effect=ValueError)),
        (FakeSession(), "not-a-jwt", lambda: []),
    ],
)
def test_log_export_failure_does_not_raise(session, token, get_resource_paths):
    """A failed send, lookup, or identity returns False instead of raising."""
    client = AuditClient(API_CONFIG, session=session)
    assert not log_export(client, token, {}, get_resource_paths, EXPORT_DETAILS)
