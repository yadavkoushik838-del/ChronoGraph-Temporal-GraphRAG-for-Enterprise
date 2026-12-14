from __future__ import annotations

import json
import os
from typing import Any

import httpx
import pytest

from app.connectors.base import ConnectorAuthError
from app.connectors.github import GitHubConnector
from app.connectors.jira import JiraConnector
from app.connectors.manager import ConnectorManager
from app.connectors.slack import SlackConnector
from app.graph.neo4j_store import GraphStore


def _make_slack_transport(
    rate_limit_once: bool = False,
    invalid_auth: bool = False,
    secret: str = "xoxb-test-secret",
) -> httpx.MockTransport:
    calls: dict[str, int] = {"history": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == f"Bearer {secret}"
        path = request.url.path.split("/")[-1]

        if invalid_auth:
            return httpx.Response(200, json={"ok": False, "error": "invalid_auth"})

        if path == "auth.test":
            return httpx.Response(
                200,
                json={"ok": True, "team": "Acme Platform", "user": "chronograph-bot", "url": "https://acme.slack.com"},
            )
        if path == "conversations.list":
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "channels": [{"id": "C100", "name": "platform-arch"}],
                    "response_metadata": {"next_cursor": ""},
                },
            )
        if path == "conversations.history":
            calls["history"] += 1
            if rate_limit_once and calls["history"] == 1:
                return httpx.Response(429, headers={"Retry-After": "0"}, json={"ok": False})
            cursor = request.url.params.get("cursor")
            if not cursor:
                return httpx.Response(
                    200,
                    json={
                        "ok": True,
                        "has_more": True,
                        "response_metadata": {"next_cursor": "page2"},
                        "messages": [
                            {
                                "type": "message",
                                "ts": "1681827300.000100",
                                "user": "U01",
                                "reply_count": 1,
                                "text": "Chen proposed migrating Payments API from AWS to GCP.",
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "has_more": False,
                    "response_metadata": {"next_cursor": ""},
                    "messages": [
                        {
                            "type": "message",
                            "ts": "1681900000.000200",
                            "user": "U02",
                            "text": "Alice noted Kubernetes cluster cost concerns on AWS.",
                        }
                    ],
                },
            )
        if path == "conversations.replies":
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "messages": [
                        {"ts": "1681827300.000100", "user": "U01", "text": "root"},
                        {"ts": "1681827900.000100", "user": "U02", "text": "Agreed on a GKE pilot."},
                    ],
                },
            )
        if path == "users.info":
            uid = request.url.params.get("user")
            names = {"U01": "Chen", "U02": "Alice"}
            return httpx.Response(
                200,
                json={"ok": True, "user": {"profile": {"real_name": names.get(uid or "", "Engineer")}}},
            )
        return httpx.Response(404, json={"ok": False, "error": "not_found"})

    return httpx.MockTransport(handler)


def test_slack_connector_pagination_threads_rate_limit_and_auth():
    unconfigured = SlackConnector(bot_token="", channel_ids=[])
    assert unconfigured.is_configured() is False
    assert unconfigured.test_connection()["ok"] is False
    with pytest.raises(ConnectorAuthError):
        unconfigured.fetch_records()

    bad = SlackConnector(
        bot_token="xoxb-bad",
        transport=_make_slack_transport(invalid_auth=True, secret="xoxb-bad"),
    )
    with pytest.raises(ConnectorAuthError):
        bad.fetch_records()

    slack = SlackConnector(
        bot_token="xoxb-test-secret",
        workspace_name="Acme",
        channel_ids=[],
        sleep_fn=lambda _: None,
        transport=_make_slack_transport(rate_limit_once=True),
    )
    test_res = slack.test_connection()
    assert test_res["ok"] is True
    assert test_res["bot_user"] == "chronograph-bot"

    records, next_cursor, warnings = slack.fetch_records(limit=25)
    assert warnings == []
    assert len(records) == 2
    assert next_cursor == "1681900000.000200"
    assert records[0]["user"] == "Chen"
    assert "Alice replied: Agreed on a GKE pilot." in records[0]["text"]
    assert records[0]["permalink"].startswith("https://acme.slack.com/archives/C100/")
    assert records[0]["synthetic"] is False


def test_github_connector_pagination_reviews_and_commits():
    rate_state = {"calls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == "Bearer ghp_secret"
        path = request.url.path
        if path == "/user":
            return httpx.Response(200, json={"login": "chronograph-sync"})
        if path == "/repos/acme/infra/issues":
            rate_state["calls"] += 1
            if rate_state["calls"] == 1:
                return httpx.Response(403, headers={"X-RateLimit-Remaining": "0", "Retry-After": "0"})
            if request.url.params.get("page") == "2":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "number": 102,
                            "title": "Enable Cloud SQL read replicas",
                            "body": "Priya approved the migration cutover.",
                            "state": "closed",
                            "updated_at": "2023-09-12T10:00:00Z",
                            "user": {"login": "Priya"},
                            "labels": [{"name": "gcp"}],
                            "comments": 0,
                            "html_url": "https://github.com/acme/infra/issues/102",
                        }
                    ],
                )
            return httpx.Response(
                200,
                headers={"Link": '<https://api.github.com/repos/acme/infra/issues?page=2>; rel="next"'},
                json=[
                    {
                        "number": 101,
                        "title": "Migrate staging cluster to GKE",
                        "body": "Chen proposed moving staging to GCP.",
                        "state": "closed",
                        "updated_at": "2023-08-28T09:00:00Z",
                        "user": {"login": "Chen"},
                        "labels": [{"name": "migration"}],
                        "comments": 1,
                        "pull_request": {"merged_at": "2023-08-28T09:00:00Z"},
                        "html_url": "https://github.com/acme/infra/pull/101",
                    }
                ],
            )
        if path == "/repos/acme/infra/issues/101/comments":
            return httpx.Response(
                200,
                json=[{"user": {"login": "Alice"}, "body": "Confirmed latency targets met."}],
            )
        if path == "/repos/acme/infra/pulls/101/reviews":
            return httpx.Response(
                200,
                json=[{"user": {"login": "Marcus"}, "state": "CHANGES_REQUESTED", "body": "Need backup plan."}],
            )
        if path == "/repos/acme/infra/commits":
            return httpx.Response(
                200,
                json=[
                    {
                        "sha": "deadbeef1234567",
                        "html_url": "https://github.com/acme/infra/commit/deadbeef",
                        "author": {"login": "Chen"},
                        "commit": {
                            "message": "feat: provision GKE Autopilot Terraform module",
                            "author": {"name": "Chen", "date": "2023-09-01T12:00:00Z"},
                        },
                    }
                ],
            )
        return httpx.Response(404)

    gh = GitHubConnector(
        token="ghp_secret",
        repos=["acme/infra"],
        sleep_fn=lambda _: None,
        transport=httpx.MockTransport(handler),
    )
    assert gh.test_connection()["login"] == "chronograph-sync"
    records, cursor, warnings = gh.fetch_records(limit=20)
    assert warnings == []
    assert len(records) == 3
    assert cursor == "2023-09-12T10:00:00Z"
    pr = next(r for r in records if r["kind"] == "pull_request")
    assert "Alice commented: Confirmed latency targets met." in pr["body"]
    assert "Marcus review [CHANGES_REQUESTED]: Need backup plan." in pr["body"]
    assert pr["synthetic"] is False


def test_jira_connector_adf_transitions_fallback_and_auth_modes():
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/rest/api/3/myself":
            return httpx.Response(200, json={"displayName": "Elena", "emailAddress": "elena@acme.dev"})
        if path == "/rest/api/3/search/jql":
            # Force fallback to /rest/api/2/search
            return httpx.Response(410, text="Endpoint removed")
        if path == "/rest/api/2/search":
            return httpx.Response(
                200,
                json={
                    "total": 1,
                    "isLast": True,
                    "issues": [
                        {
                            "key": "INFRA-42",
                            "fields": {
                                "summary": "Evaluate GCP Kubernetes Engine pricing",
                                "description": {
                                    "type": "doc",
                                    "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Marcus reviewed GKE committed discounts."}]}],
                                },
                                "created": "2023-05-10T08:00:00Z",
                                "updated": "2023-06-01T14:30:00Z",
                                "reporter": {"displayName": "Marcus"},
                                "assignee": {"displayName": "Chen"},
                                "issuetype": {"name": "Task"},
                                "status": {"name": "Approved"},
                                "labels": ["gcp", "finops"],
                                "comment": {
                                    "comments": [
                                        {
                                            "author": {"displayName": "Alice"},
                                            "body": {"type": "doc", "content": [{"type": "text", "text": "SOC2 controls verified."}]},
                                        }
                                    ]
                                },
                            },
                            "changelog": {
                                "histories": [
                                    {
                                        "author": {"displayName": "Maya"},
                                        "items": [{"field": "status", "fromString": "In Review", "toString": "Approved"}],
                                    }
                                ]
                            },
                        }
                    ],
                },
            )
        return httpx.Response(404)

    jira = JiraConnector(
        base_url="https://acme.atlassian.net",
        email="elena@acme.dev",
        api_token="atlassian-secret-token",
        project_keys=["INFRA"],
        transport=httpx.MockTransport(handler),
    )
    assert jira.test_connection()["account"] == "Elena"
    records, cursor, warnings = jira.fetch_records(since="2023-05-01T00:00:00Z")
    assert warnings == []
    assert cursor == "2023-06-01T14:30:00Z"
    assert len(records) == 1
    issue = records[0]
    assert issue["id"] == "INFRA-42"
    assert "Marcus reviewed GKE committed discounts." in issue["description"]
    assert "Maya transitioned status from In Review to Approved" in issue["description"]
    assert issue["comments"][0]["body"] == "SOC2 controls verified."
    assert issue["synthetic"] is False


def test_connector_manager_syncs_and_deduplicates_provenance(tmp_path):
    def gh_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/repos/acme/platform/issues":
            return httpx.Response(
                200,
                json=[
                    {
                        "number": 7,
                        "title": "Approve AWS to GCP migration RFC",
                        "body": "Alice decided to approve GCP GKE adoption after Chen resolved cost concerns.",
                        "state": "closed",
                        "updated_at": "2023-08-28T09:00:00Z",
                        "user": {"login": "Alice"},
                        "comments": 0,
                        "pull_request": {"merged_at": "2023-08-28T09:00:00Z"},
                        "html_url": "https://github.com/acme/platform/pull/7",
                    }
                ],
            )
        if request.url.path == "/repos/acme/platform/commits":
            return httpx.Response(200, json=[])
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    gh = GitHubConnector(
        token="ghp_mock",
        repos=["acme/platform"],
        transport=httpx.MockTransport(gh_handler),
    )
    manager = ConnectorManager(storage_dir=str(tmp_path), connectors={"github": gh})

    first = manager.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert first["records_fetched"] == 1
    assert first["records_valid"] == 1
    assert first["records_duplicates"] == 0
    assert first["entities_extracted"] >= 2
    assert first["cursor_after"] == "2023-08-28T09:00:00Z"

    src = store.local_store.sources["github-acme-platform-pr-7"]
    assert src["synthetic"] is False
    assert src["original_ref"] == "https://github.com/acme/platform/pull/7"

    analytics = store.get_analytics()
    assert analytics["totals"]["source_records"] == 1
    assert analytics["totals"]["synthetic_records"] == 0

    state_file = tmp_path / "connector_state.json"
    saved = json.loads(state_file.read_text(encoding="utf-8"))
    assert saved["github"]["cursor"] == "2023-08-28T09:00:00Z"

    # Incremental second run with overlapping event must deduplicate without creating duplicates
    second = manager.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert second["records_valid"] == 0
    assert second["records_duplicates"] == 1
    assert store.get_analytics()["totals"]["source_records"] == 1


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_SAAS_TESTS") != "1" or not os.getenv("GITHUB_TOKEN"),
    reason="Live GitHub test requires RUN_LIVE_SAAS_TESTS=1 and GITHUB_TOKEN.",
)
def test_live_github_connector_auth():
    res = GitHubConnector().test_connection()
    assert res["ok"] is True


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_SAAS_TESTS") != "1" or not os.getenv("SLACK_BOT_TOKEN"),
    reason="Live Slack test requires RUN_LIVE_SAAS_TESTS=1 and SLACK_BOT_TOKEN.",
)
def test_live_slack_connector_auth():
    res = SlackConnector().test_connection()
    assert res["ok"] is True


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_SAAS_TESTS") != "1"
    or not os.getenv("JIRA_BASE_URL")
    or not os.getenv("JIRA_API_TOKEN"),
    reason="Live Jira test requires RUN_LIVE_SAAS_TESTS=1, JIRA_BASE_URL, and JIRA_API_TOKEN.",
)
def test_live_jira_connector_auth():
    res = JiraConnector().test_connection()
    assert res["ok"] is True
