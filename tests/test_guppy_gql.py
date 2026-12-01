import json

import pytest

from pelican.graphql import base_gql
from pelican.graphql.guppy_gql import GuppyGQL

FILTERS = json.dumps({"filter": {"=": {"project_id": "a-x"}}})


class FakeResponse:
    """A successful Guppy response with a JSON body."""

    status_code = 200

    def __init__(self, body: dict) -> None:
        self.body = body

    def json(self) -> dict:
        return self.body


def histogram(*keys: object) -> dict:
    """Build a Guppy `auth_resource_path` histogram response for `subject`."""
    buckets = [{"key": key} for key in keys]
    return {
        "data": {
            "_aggregation": {"subject": {"auth_resource_path": {"histogram": buckets}}}
        }
    }


def query_paths(
    monkeypatch: pytest.MonkeyPatch, body: dict
) -> tuple[list[str], list[tuple[str, dict]]]:
    """Run the `subject` path query against a Guppy that answers with `body`."""
    sent = []

    def post(url: str, json: dict, headers: dict) -> FakeResponse:
        sent.append((url, json))
        return FakeResponse(body)

    monkeypatch.setattr(base_gql.requests, "post", post)
    gql = GuppyGQL(node="subject", hostname="http://revproxy", access_token="token")
    return gql.auth_resource_paths(FILTERS), sent


def test_auth_resource_paths_sorted_without_missing_data(monkeypatch):
    """The histogram's paths come back sorted, without the missing-data bucket."""
    paths, _ = query_paths(
        monkeypatch,
        histogram("/programs/b/projects/y", "no data", "/programs/a/projects/x", None),
    )
    assert paths == ["/programs/a/projects/x", "/programs/b/projects/y"]


def test_auth_resource_paths_send_the_filter(monkeypatch):
    """The query goes to Guppy's GraphQL endpoint with the export's filter."""
    _, sent = query_paths(monkeypatch, histogram())
    assert [(url, body["variables"]) for url, body in sent] == [
        ("http://revproxy/guppy/graphql", json.loads(FILTERS))
    ]


def test_auth_resource_paths_query_error_raises(monkeypatch):
    """A Guppy query error raises instead of returning no paths."""
    with pytest.raises(ValueError):
        query_paths(monkeypatch, {"data": None, "errors": [{"message": "bad field"}]})
