from __future__ import annotations

import os
import threading
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from app.connectors.base import ConnectorAuthError, ConnectorError, ConnectorStateStore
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

    reloaded_store = ConnectorStateStore(tmp_path)
    try:
        saved = reloaded_store.get("github")
        assert saved["cursor"] == "2023-08-28T09:00:00Z"
    finally:
        reloaded_store.close()

    # Incremental second run with overlapping event must deduplicate without creating duplicates
    second = manager.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert second["records_valid"] == 0
    assert second["records_duplicates"] == 1
    assert store.get_analytics()["totals"]["source_records"] == 1


def test_connector_manager_reconciles_github_pr_and_jira_updates(tmp_path):
    gh_phase = {"step": 1}

    def gh_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/repos/acme/platform/issues":
            if gh_phase["step"] == 1:
                return httpx.Response(
                    200,
                    json=[
                        {
                            "number": 42,
                            "title": "Evaluate AWS RDS vs Cloud SQL",
                            "body": "Chen proposed evaluating Cloud SQL.",
                            "state": "open",
                            "updated_at": "2023-06-01T10:00:00Z",
                            "user": {"login": "Chen"},
                            "comments": 0,
                            "pull_request": {},
                            "html_url": "https://github.com/acme/platform/pull/42",
                        }
                    ],
                )
            return httpx.Response(
                200,
                json=[
                    {
                        "number": 42,
                        "title": "Evaluate AWS RDS vs Cloud SQL",
                        "body": "Chen proposed evaluating Cloud SQL.",
                        "state": "closed",
                        "updated_at": "2023-06-05T15:00:00Z",
                        "user": {"login": "Chen"},
                        "comments": 0,
                        "pull_request": {"merged_at": "2023-06-05T15:00:00Z"},
                        "html_url": "https://github.com/acme/platform/pull/42",
                    }
                ],
            )
        if request.url.path == "/repos/acme/platform/pulls/42/reviews":
            if gh_phase["step"] == 1:
                return httpx.Response(200, json=[])
            return httpx.Response(
                200,
                json=[{"user": {"login": "Priya"}, "state": "APPROVED", "body": "SOC2 verified on GCP Cloud SQL."}],
            )
        if request.url.path == "/repos/acme/platform/commits":
            return httpx.Response(200, json=[])
        return httpx.Response(404)

    jira_phase = {"step": 1}

    def jira_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            if jira_phase["step"] == 1:
                return httpx.Response(
                    200,
                    json={
                        "isLast": True,
                        "issues": [
                            {
                                "key": "OPS-99",
                                "fields": {
                                    "summary": "Review Kubernetes throttling incident",
                                    "description": {"type": "doc", "content": [{"type": "text", "text": "Marcus reported EKS control-plane throttling."}]},
                                    "updated": "2023-07-01T09:00:00Z",
                                    "reporter": {"displayName": "Marcus"},
                                    "status": {"name": "Open"},
                                    "comment": {"total": 0, "comments": []},
                                },
                                "changelog": {"histories": []},
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "isLast": True,
                    "issues": [
                        {
                            "key": "OPS-99",
                            "fields": {
                                "summary": "Review Kubernetes throttling incident",
                                "description": {"type": "doc", "content": [{"type": "text", "text": "Marcus resolved incident by migrating to GKE Autopilot."}]},
                                "updated": "2023-07-10T11:30:00Z",
                                "reporter": {"displayName": "Marcus"},
                                "status": {"name": "Done"},
                                "comment": {
                                    "total": 1,
                                    "comments": [
                                        {"author": {"displayName": "Maya"}, "body": {"type": "doc", "content": [{"type": "text", "text": "Maya approved GKE Autopilot rollout."}]}}
                                    ],
                                },
                            },
                            "changelog": {
                                "histories": [
                                    {"author": {"displayName": "Maya"}, "items": [{"field": "status", "fromString": "Open", "toString": "Done"}]}
                                ]
                            },
                        }
                    ],
                },
            )
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    gh = GitHubConnector(token="ghp_mock", repos=["acme/platform"], transport=httpx.MockTransport(gh_handler))
    jira = JiraConnector(base_url="https://acme.atlassian.net", email="ops@acme.dev", api_token="tok", project_keys=["OPS"], transport=httpx.MockTransport(jira_handler))
    manager = ConnectorManager(storage_dir=str(tmp_path), connectors={"github": gh, "jira": jira})

    gh_first = manager.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert gh_first["records_valid"] == 1
    assert gh_first["records_updated"] == 0

    gh_phase["step"] = 2
    gh_second = manager.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert gh_second["records_valid"] == 1
    assert gh_second["records_updated"] == 1
    assert "Priya review [APPROVED]: SOC2 verified on GCP Cloud SQL." in store.local_store.sources["github-acme-platform-pr-42"]["text"]
    assert "SOC2" in store.local_store.sources["github-acme-platform-pr-42"]["entities"]

    # Third unchanged sync must be strictly idempotent
    gh_third = manager.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert gh_third["records_valid"] == 0
    assert gh_third["records_updated"] == 0
    assert gh_third["records_duplicates"] == 1

    jira_first = manager.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    assert jira_first["records_valid"] == 1
    assert jira_first["records_updated"] == 0

    jira_phase["step"] = 2
    jira_second = manager.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    assert jira_second["records_valid"] == 1
    assert jira_second["records_updated"] == 1
    assert "Maya transitioned status from Open to Done" in store.local_store.sources["OPS-99"]["text"]
    assert store.get_analytics()["totals"]["source_records"] == 2

    jira_third = manager.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    assert jira_third["records_valid"] == 0
    assert jira_third["records_duplicates"] == 1


def test_per_target_cursors_isolated_across_slack_github_and_jira(tmp_path):
    slack_seen_oldest: dict[str, list[str | None]] = {"C100": [], "C200": []}

    def slack_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.split("/")[-1]
        if path == "auth.test":
            return httpx.Response(200, json={"ok": True, "team": "Acme", "url": "https://acme.slack.com"})
        if path == "conversations.history":
            ch = request.url.params.get("channel", "")
            oldest = request.url.params.get("oldest")
            slack_seen_oldest.setdefault(ch, []).append(oldest)
            if ch == "C100":
                msgs = [] if oldest and float(oldest) >= 1700000000.0 else [{"ts": "1700000000.000100", "user": "U1", "text": "Alice discussed EKS costs."}]
                return httpx.Response(200, json={"ok": True, "has_more": False, "messages": msgs})
            if ch == "C200":
                msgs = [] if oldest and float(oldest) >= 1680000000.0 else [{"ts": "1680000000.000100", "user": "U2", "text": "Bob proposed GCP GKE."}]
                return httpx.Response(200, json={"ok": True, "has_more": False, "messages": msgs})
        if path == "users.info":
            return httpx.Response(200, json={"ok": True, "user": {"profile": {"real_name": "Engineer"}}})
        return httpx.Response(404)

    gh_seen_since: dict[str, list[str | None]] = {}

    def gh_handler(request: httpx.Request) -> httpx.Response:
        parts = [p for p in request.url.path.split("/") if p]
        if len(parts) >= 4 and parts[0] == "repos" and parts[3] == "issues":
            repo = f"{parts[1]}/{parts[2]}"
            gh_seen_since.setdefault(repo, []).append(request.url.params.get("since"))
            if repo == "acme/infra":
                return httpx.Response(200, json=[{"number": 1, "title": "Infra PR", "body": "Chen tested GCP.", "updated_at": "2024-02-01T00:00:00Z", "user": {"login": "Chen"}, "comments": 0, "pull_request": {}, "html_url": "https://github.com/acme/infra/pull/1"}])
            if repo == "acme/api":
                return httpx.Response(200, json=[{"number": 2, "title": "API PR", "body": "Elena updated Payments API.", "updated_at": "2023-05-01T00:00:00Z", "user": {"login": "Elena"}, "comments": 0, "pull_request": {}, "html_url": "https://github.com/acme/api/pull/2"}])
        return httpx.Response(200, json=[])

    jira_jqls: list[str] = []

    def jira_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            jql = request.url.params.get("jql", "")
            jira_jqls.append(jql)
            if 'project IN ("ARCH")' in jql and "2024-02-01" not in jql:
                return httpx.Response(200, json={"isLast": True, "issues": [{"key": "ARCH-1", "fields": {"summary": "ARCH item", "description": "Architecture review.", "updated": "2024-02-01T10:00:00Z", "comment": {"comments": []}}}]})
            if 'project IN ("OPS")' in jql and "2023-06-01" not in jql:
                return httpx.Response(200, json={"isLast": True, "issues": [{"key": "OPS-1", "fields": {"summary": "OPS item", "description": "Operations runbook.", "updated": "2023-06-01T10:00:00Z", "comment": {"comments": []}}}]})
            return httpx.Response(200, json={"isLast": True, "issues": []})
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    slack = SlackConnector(bot_token="mock-slack-token", channel_ids=["C100", "C200"], transport=httpx.MockTransport(slack_handler))
    gh = GitHubConnector(token="ghp-multi", repos=["acme/infra"], transport=httpx.MockTransport(gh_handler))
    jira = JiraConnector(base_url="https://acme.atlassian.net", email="ops@acme.dev", api_token="tok", project_keys=["ARCH", "OPS"], transport=httpx.MockTransport(jira_handler))
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"slack": slack, "github": gh, "jira": jira})

    # Slack run 1 stops at limit=1 after C100; C200 must keep an empty cursor rather than inheriting C100's 1700000000
    s1 = mgr.sync_connector("slack", graph_store=store, limit=1, extraction_mode="heuristic")
    assert s1["target_cursors_after"] == {"C100": "1700000000.000100"}

    # Slack run 2 queries C100 with oldest=1700000000.000100 and C200 with oldest=None so historical 1680000000 arrives
    s2 = mgr.sync_connector("slack", graph_store=store, limit=10, extraction_mode="heuristic")
    assert slack_seen_oldest["C100"] == [None, "1700000000.000100"]
    assert slack_seen_oldest["C200"] == [None]
    assert s2["target_cursors_after"]["C200"] == "1680000000.000100"
    assert "slack-C200-1680000000.000100" in store.local_store.sources

    # GitHub newly added second repository must NOT inherit first repo's newer cursor
    mgr.sync_connector("github", graph_store=store, targets=["acme/infra"], extraction_mode="heuristic")
    gh2 = mgr.sync_connector("github", graph_store=store, targets=["acme/infra", "acme/api"], extraction_mode="heuristic")
    assert gh_seen_since["acme/api"] == [None]
    assert gh2["target_cursors_after"]["acme/infra"] == "2024-02-01T00:00:00Z"
    assert gh2["target_cursors_after"]["acme/api"] == "2023-05-01T00:00:00Z"

    # Jira maintains independent JQL cursors per project and blocks invalid JQL project keys
    mgr.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    jira2 = mgr.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    assert jira2["target_cursors_after"] == {"ARCH": "2024-02-01T10:00:00Z", "OPS": "2023-06-01T10:00:00Z"}
    assert any('project IN ("ARCH") AND updated >= "2024-02-01 10:00"' in q for q in jira_jqls)
    assert any('project IN ("OPS") AND updated >= "2023-06-01 10:00"' in q for q in jira_jqls)

    from app.connectors.base import ConnectorError

    with pytest.raises(ConnectorError, match="Invalid Jira project key"):
        jira.fetch_records(targets=['OPS" OR 1=1'])


def test_base_connector_retries_transient_503():
    attempts = {"n": 0}

    def retry_handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] == 1:
            return httpx.Response(503, headers={"Retry-After": "0"}, json={"error": "unavailable"})
        return httpx.Response(200, json={"login": "recovered-bot"})

    gh = GitHubConnector(
        token="ghp_retry",
        repos=["acme/infra"],
        max_retries=2,
        sleep_fn=lambda _: None,
        transport=httpx.MockTransport(retry_handler),
    )
    res = gh.test_connection()
    assert res["ok"] is True
    assert res["login"] == "recovered-bot"
    assert attempts["n"] == 2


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


def test_connector_cursors_do_not_advance_past_failed_records(tmp_path, monkeypatch):
    from app.services import ingestion_service

    class _MultiRepoGitHubStub:
        configured_repos = ["acme/alpha", "acme/beta"]

        def fetch_with_target_cursors(self, *, since=None, targets=None, limit=100, target_cursors=None):
            records = [
                {
                    "id": "github-acme-alpha-pr-1",
                    "source": "github",
                    "kind": "pull_request",
                    "repository": "acme/alpha",
                    "number": 1,
                    "title": "Alpha failing PR",
                    "body": "Alice proposed Kubernetes rollout for alpha.",
                    "author": "Alice",
                    "timestamp": "2024-03-01T10:00:00Z",
                    "synthetic": False,
                },
                {
                    "id": "github-acme-beta-pr-2",
                    "source": "github",
                    "kind": "pull_request",
                    "repository": "acme/beta",
                    "number": 2,
                    "title": "Beta succeeding PR",
                    "body": "Bob implemented GCP PubSub for beta.",
                    "author": "Bob",
                    "timestamp": "2024-03-02T10:00:00Z",
                    "synthetic": False,
                },
            ]
            return (
                records,
                "2024-03-02T10:00:00Z",
                {
                    "acme/alpha": "2024-03-01T10:00:00Z",
                    "acme/beta": "2024-03-02T10:00:00Z",
                },
                [],
            )

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    mgr = ConnectorManager(storage_dir=str(tmp_path))
    mgr.connectors["github"] = _MultiRepoGitHubStub()  # type: ignore[assignment]
    mgr.state_store.update(
        "github",
        {
            "cursor": "2024-02-01T00:00:00Z",
            "target_cursors": {
                "acme/alpha": "2024-02-01T00:00:00Z",
                "acme/beta": "2024-02-01T00:00:00Z",
            },
        },
    )

    real_extract = ingestion_service.extract_structured_record

    def _fail_alpha_only(record_dict, **kwargs):
        if record_dict.get("id") == "github-acme-alpha-pr-1":
            raise RuntimeError("transient LLM parse failure on alpha")
        return real_extract(record_dict, **kwargs)

    monkeypatch.setattr(ingestion_service, "extract_structured_record", _fail_alpha_only)

    sync1 = mgr.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert sync1["records_valid"] == 1
    assert sync1["records_failed"] == 1
    # Beta succeeded cleanly so its target cursor advances; Alpha failed so BOTH Alpha and summary cursors stay put
    assert sync1["target_cursors_after"]["acme/beta"] == "2024-03-02T10:00:00Z"
    assert sync1["target_cursors_after"]["acme/alpha"] == "2024-02-01T00:00:00Z"
    assert sync1["cursor_after"] == "2024-02-01T00:00:00Z"
    saved_after_fail = mgr.state_store.get("github")
    assert saved_after_fail["target_cursors"]["acme/alpha"] == "2024-02-01T00:00:00Z"
    assert saved_after_fail["last_error"] is not None
    assert "github-acme-alpha-pr-1" not in store.get_seen_id_hashes()
    assert "github-acme-beta-pr-2" in store.get_seen_id_hashes()

    # Now recover extraction; retrying retries only Alpha, skips Beta as duplicate, and advances all cursors
    monkeypatch.setattr(ingestion_service, "extract_structured_record", real_extract)
    sync2 = mgr.sync_connector("github", graph_store=store, extraction_mode="heuristic")
    assert sync2["records_valid"] == 1
    assert sync2["records_duplicates"] == 1
    assert sync2["records_failed"] == 0
    assert sync2["target_cursors_after"] == {
        "acme/alpha": "2024-03-01T10:00:00Z",
        "acme/beta": "2024-03-02T10:00:00Z",
    }
    assert sync2["cursor_after"] == "2024-03-02T10:00:00Z"
    assert mgr.state_store.get("github")["last_error"] is None
    assert "github-acme-alpha-pr-1" in store.get_seen_id_hashes()


def test_jira_pagination_missing_is_last_empty_repeated_and_errors(tmp_path):
    from app.connectors.base import ConnectorError

    # 1. Missing isLast with startAt + total (Jira REST v2 style) must fetch ALL pages cleanly
    def v2_no_is_last_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            return httpx.Response(410, text="gone")
        if request.url.path == "/rest/api/2/search":
            start_at = int(request.url.params.get("startAt", "0"))
            pages = {
                0: [
                    {"key": "PLAT-1", "fields": {"summary": "Issue 1", "description": "Alice evaluated GCP.", "updated": "2024-01-01T10:00:00Z", "comment": {"comments": []}}},
                    {"key": "PLAT-2", "fields": {"summary": "Issue 2", "description": "Bob evaluated Kubernetes.", "updated": "2024-01-02T10:00:00Z", "comment": {"comments": []}}},
                ],
                2: [
                    {"key": "PLAT-3", "fields": {"summary": "Issue 3", "description": "Chen configured Terraform.", "updated": "2024-01-03T10:00:00Z", "comment": {"comments": []}}},
                    {"key": "PLAT-4", "fields": {"summary": "Issue 4", "description": "Maya reviewed Prometheus.", "updated": "2024-01-04T10:00:00Z", "comment": {"comments": []}}},
                ],
                4: [
                    {"key": "PLAT-5", "fields": {"summary": "Issue 5", "description": "Priya finalized Neo4j.", "updated": "2024-01-05T10:00:00Z", "comment": {"comments": []}}},
                ],
            }
            # Note: deliberately omit "isLast" key and pass malformed string maxResults check elsewhere
            return httpx.Response(
                200,
                json={"startAt": start_at, "maxResults": 2, "total": 5, "issues": pages.get(start_at, [])},
            )
        return httpx.Response(404)

    jira_v2 = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["PLAT"],
        transport=httpx.MockTransport(v2_no_is_last_handler),
    )
    recs, cursor, warns = jira_v2.fetch_records(limit=20)
    assert warns == []
    assert [r["id"] for r in recs] == ["PLAT-1", "PLAT-2", "PLAT-3", "PLAT-4", "PLAT-5"]
    assert cursor == "2024-01-05T10:00:00Z"

    # 2. Repeated page loop + empty page safety
    def repeated_page_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            return httpx.Response(
                200,
                json={
                    "nextPageToken": "tok-loop",
                    "issues": [
                        {"key": "LOOP-1", "fields": {"summary": "Stuck page", "updated": "2024-01-01T10:00:00Z", "comment": {"comments": []}}}
                    ],
                },
            )
        return httpx.Response(404)

    jira_loop = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["LOOP"],
        transport=httpx.MockTransport(repeated_page_handler),
    )
    loop_recs, loop_cursor, loop_warns = jira_loop.fetch_records(since="2023-12-01T00:00:00Z", limit=50)
    assert len(loop_recs) == 1
    assert any("duplicate page" in w.lower() or "repeated" in w.lower() for w in loop_warns)
    # Cursor must NOT advance when pagination aborted on duplicate page!
    assert loop_cursor == "2023-12-01T00:00:00Z"

    def empty_page_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"total": "not-an-int", "issues": []})

    jira_empty = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["EMPTY"],
        transport=httpx.MockTransport(empty_page_handler),
    )
    empty_recs, empty_cursor, empty_warns = jira_empty.fetch_records(since="2024-01-01T00:00:00Z")
    assert empty_recs == []
    assert empty_cursor == "2024-01-01T00:00:00Z"
    assert empty_warns == []

    # 3. Independent target isolation: OPS fails Page 2 API error while ARCH succeeds and keeps its cursor
    def multi_proj_err_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            jql = request.url.params.get("jql", "")
            start_at = int(request.url.params.get("startAt", "0"))
            if 'project IN ("ARCH")' in jql:
                return httpx.Response(
                    200,
                    json={
                        "isLast": True,
                        "issues": [
                            {"key": "ARCH-10", "fields": {"summary": "ARCH healthy", "description": "Alice chose GCP.", "updated": "2024-04-01T12:00:00Z", "comment": {"comments": []}}}
                        ],
                    },
                )
            if 'project IN ("OPS")' in jql:
                if start_at == 0:
                    return httpx.Response(
                        200,
                        json={
                            "startAt": 0,
                            "maxResults": 1,
                            "total": 2,
                            "issues": [
                                {"key": "OPS-10", "fields": {"summary": "OPS p1", "updated": "2024-04-01T09:00:00Z", "comment": {"comments": []}}}
                            ],
                        },
                    )
                return httpx.Response(500, text="upstream jira server error")
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    jira_err = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["ARCH", "OPS"],
        max_retries=0,
        transport=httpx.MockTransport(multi_proj_err_handler),
    )
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"jira": jira_err})
    mgr.state_store.update("jira", {"cursor": "2024-03-01T00:00:00Z", "target_cursors": {"ARCH": "2024-03-01T00:00:00Z", "OPS": "2024-03-01T00:00:00Z"}})
    res = mgr.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    assert res["target_cursors_after"]["ARCH"] == "2024-04-01T12:00:00Z"
    assert res["target_cursors_after"]["OPS"] == "2024-03-01T00:00:00Z"
    assert res["cursor_after"] == "2024-03-01T00:00:00Z"
    assert "OPS" in res["target_errors"]
    assert "ARCH-10" in store.get_seen_id_hashes()

    # Single failing project raises ConnectorError directly
    jira_single_fail = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["OPS"],
        max_retries=0,
        transport=httpx.MockTransport(lambda req: httpx.Response(500, text="jira down")),
    )
    with pytest.raises(ConnectorError, match="HTTP 500"):
        jira_single_fail.fetch_records()


def test_jira_timezone_offsets_fractional_seconds_and_jql_ordering(tmp_path):
    seen_jqls: list[str] = []
    phase = {"step": 1}

    def tz_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/rest/api/3/search/jql":
            return httpx.Response(404)
        jql = request.url.params.get("jql", "")
        seen_jqls.append(jql)
        if phase["step"] == 1:
            return httpx.Response(
                200,
                json={
                    "isLast": True,
                    "issues": [
                        # 20:15:30.250+05:30 == 14:45:30.250000Z
                        {"key": "TZ-1", "fields": {"summary": "IST update", "description": "Alice discussed GCP.", "updated": "2024-02-01T20:15:30.250+0530", "comment": {"comments": []}}},
                        # 10:30:45-04:00 == 14:30:45Z (earlier in UTC even though 14:30 < 20:15)
                        {"key": "TZ-2", "fields": {"summary": "EDT update", "description": "Bob reviewed AWS.", "updated": "2024-02-01T10:30:45-04:00", "comment": {"comments": []}}},
                        # Legacy space format == 14:45:30.500000Z (strictly latest UTC)
                        {"key": "TZ-3", "fields": {"summary": "Legacy fractional", "description": "Chen tuned Kubernetes.", "updated": "2024-02-01 14:45:30.500", "comment": {"comments": []}}},
                    ],
                },
            )
        # Step 2: minute-level JQL returns an older boundary issue (< 14:45:30.500Z), exact boundary duplicate, and newer fractional issue
        return httpx.Response(
            200,
            json={
                "isLast": True,
                "issues": [
                    {"key": "TZ-OLD", "fields": {"summary": "Older sub-minute", "description": "Old event.", "updated": "2024-02-01T14:45:10Z", "comment": {"comments": []}}},
                    {"key": "TZ-3", "fields": {"summary": "Legacy fractional", "description": "Chen tuned Kubernetes.", "updated": "2024-02-01 14:45:30.500", "comment": {"comments": []}}},
                    {"key": "TZ-4", "fields": {"summary": "Newer fractional", "description": "Maya approved Terraform.", "updated": "2024-02-01T14:45:30.900Z", "comment": {"comments": []}}},
                ],
            },
        )

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    jira = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["TZ"],
        transport=httpx.MockTransport(tz_handler),
    )
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"jira": jira})

    sync1 = mgr.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    assert sync1["records_valid"] == 3
    # Cursor must be exact UTC with preserved fractional seconds (not 20:15 naive string!)
    assert sync1["target_cursors_after"]["TZ"] == "2024-02-01T14:45:30.500000Z"
    assert store.local_store.sources["TZ-1"]["metadata"]["original_timestamp"] == "2024-02-01T20:15:30.250+0530"

    phase["step"] = 2
    sync2 = mgr.sync_connector("jira", graph_store=store, extraction_mode="heuristic")
    # JQL floored to UTC minute boundary 14:45; sub-minute TZ-OLD filtered client-side; TZ-3 deduped; TZ-4 ingested!
    assert 'updated >= "2024-02-01 14:45"' in seen_jqls[-1]
    assert sync2["records_fetched"] == 2
    assert sync2["records_duplicates"] == 1
    assert sync2["records_valid"] == 1
    assert sync2["target_cursors_after"]["TZ"] == "2024-02-01T14:45:30.900000Z"
    assert "TZ-OLD" not in store.get_seen_id_hashes()
    assert "TZ-4" in store.get_seen_id_hashes()

    # Optional non-UTC Jira server timezone shifts JQL date cleanly
    jira_ny = JiraConnector(
        base_url="https://jira.acme.local",
        api_token="pat-secret",
        project_keys=["TZ"],
        jql_timezone="America/New_York",
        transport=httpx.MockTransport(tz_handler),
    )
    jira_ny.fetch_records(since="2024-02-01T20:15:30.250+05:30")
    # 20:15:30+05:30 == 14:45:30 UTC == 09:45:30 EST (-05:00)
    assert 'updated >= "2024-02-01 09:45"' in seen_jqls[-1]


def test_slack_historical_backfill_multi_page_rate_limit_and_error_isolation(tmp_path):
    # Reverse-chronological history in C100: [500, 400, 300] on p1 and [200, 100] on p2
    all_c100 = [
        {"ts": "1700000500.000100", "user": "U1", "text": "Alice finalized GCP migration plan."},
        {"ts": "1700000400.000100", "user": "U1", "text": "Bob evaluated Kubernetes costs."},
        {"ts": "1700000300.000100", "user": "U1", "text": "Chen wrote Terraform modules."},
        {"ts": "1700000200.000100", "user": "U1", "text": "Maya tested Cloud SQL failover."},
        {"ts": "1700000100.000100", "user": "U1", "text": "Priya raised early AWS concerns."},
    ]
    transient = {"c100_timeouts": 0}
    c200_fail = {"enabled": False}

    def slack_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.split("/")[-1]
        if path == "auth.test":
            return httpx.Response(200, json={"ok": True, "team": "Acme", "url": "https://acme.slack.com"})
        if path == "users.info":
            return httpx.Response(200, json={"ok": True, "user": {"profile": {"real_name": "Engineer"}}})
        if path == "conversations.history":
            ch = request.url.params.get("channel")
            if ch == "C100":
                if transient["c100_timeouts"] == 0:
                    transient["c100_timeouts"] += 1
                    raise httpx.ReadTimeout("simulated transient timeout", request=request)
                oldest = request.url.params.get("oldest")
                latest = request.url.params.get("latest")
                filtered = [
                    m for m in all_c100
                    if (not oldest or float(m["ts"]) > float(oldest))
                    and (not latest or float(m["ts"]) < float(latest))
                ]
                page_limit = int(request.url.params.get("limit", "100"))
                cursor = int(request.url.params.get("cursor") or "0")
                chunk = filtered[cursor : cursor + page_limit]
                has_more = (cursor + page_limit) < len(filtered)
                next_cur = str(cursor + page_limit) if has_more else ""
                return httpx.Response(
                    200,
                    json={
                        "ok": True,
                        "has_more": has_more,
                        "response_metadata": {"next_cursor": next_cur},
                        "messages": chunk,
                    },
                )
            if ch == "C200":
                if c200_fail["enabled"]:
                    return httpx.Response(500, json={"ok": False, "error": "internal_error"})
                return httpx.Response(
                    200,
                    json={"ok": True, "has_more": False, "messages": [{"ts": "1700000600.000100", "user": "U1", "text": "C200 message."}]},
                )
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    slack = SlackConnector(
        bot_token="xoxb-backfill",
        channel_ids=["C100"],
        max_retries=2,
        sleep_fn=lambda _: None,
        transport=httpx.MockTransport(slack_handler),
    )
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"slack": slack})

    # Incremental backfill across 3 limited runs retrieves ALL 5 older messages progressively
    r1 = mgr.sync_connector("slack", graph_store=store, limit=2, extraction_mode="heuristic")
    assert r1["records_valid"] == 2
    # High watermark must NOT jump to 500 while 300/200/100 are still pending!
    assert "C100" not in r1["target_cursors_after"]
    assert r1["target_cursors_after"]["C100::before"] == "1700000400.000100"
    assert r1["cursor_after"] is None

    r2 = mgr.sync_connector("slack", graph_store=store, limit=2, extraction_mode="heuristic")
    assert r2["records_valid"] == 2
    assert r2["target_cursors_after"]["C100::before"] == "1700000200.000100"
    assert "C100" not in r2["target_cursors_after"]

    r3 = mgr.sync_connector("slack", graph_store=store, limit=2, extraction_mode="heuristic")
    assert r3["records_valid"] == 1
    assert "C100::before" not in r3["target_cursors_after"]
    assert "C100::pending_max" not in r3["target_cursors_after"]
    assert r3["target_cursors_after"]["C100"] == "1700000500.000100"
    assert r3["cursor_after"] == "1700000500.000100"
    for ts_suffix in ("100", "200", "300", "400", "500"):
        assert f"slack-C100-1700000{ts_suffix}.000100" in store.get_seen_id_hashes()

    # Re-syncing commits nothing duplicate
    r4 = mgr.sync_connector("slack", graph_store=store, limit=10, extraction_mode="heuristic")
    assert r4["records_fetched"] == 0
    assert r4["records_valid"] == 0

    # Multi-channel failure isolation: C200 fails while C100 picks up newer message cleanly
    all_c100.insert(0, {"ts": "1700000900.000100", "user": "U1", "text": "Alice deployed Neo4j cluster."})
    c200_fail["enabled"] = True
    slack_multi = SlackConnector(
        bot_token="xoxb-backfill",
        channel_ids=["C100", "C200"],
        max_retries=0,
        sleep_fn=lambda _: None,
        transport=httpx.MockTransport(slack_handler),
    )
    mgr.connectors["slack"] = slack_multi
    rm = mgr.sync_connector("slack", graph_store=store, limit=20, extraction_mode="heuristic")
    assert rm["target_cursors_after"]["C100"] == "1700000900.000100"
    assert "C200" not in rm["target_cursors_after"]
    assert "C200" in rm["target_errors"]


def test_github_independent_issue_commit_cursors_legacy_migration_and_backfill(tmp_path, monkeypatch):
    from app.services import ingestion_service

    commits_fail = {"enabled": False}
    seen_issue_since: list[str | None] = []
    seen_commit_params: list[tuple[str | None, str | None]] = []

    all_commits = [
        {"sha": "cccc4444", "html_url": "https://github.com/acme/svc/commit/cccc4444", "author": {"login": "Alice"}, "commit": {"message": "feat: commit 4", "author": {"name": "Alice", "date": "2024-04-04T10:00:00Z"}}},
        {"sha": "cccc3333", "html_url": "https://github.com/acme/svc/commit/cccc3333", "author": {"login": "Bob"}, "commit": {"message": "feat: commit 3", "author": {"name": "Bob", "date": "2024-04-03T10:00:00Z"}}},
        {"sha": "cccc2222", "html_url": "https://github.com/acme/svc/commit/cccc2222", "author": {"login": "Chen"}, "commit": {"message": "feat: commit 2", "author": {"name": "Chen", "date": "2024-04-02T10:00:00Z"}}},
        {"sha": "cccc1111", "html_url": "https://github.com/acme/svc/commit/cccc1111", "author": {"login": "Maya"}, "commit": {"message": "feat: commit 1", "author": {"name": "Maya", "date": "2024-04-01T10:00:00Z"}}},
    ]

    def gh_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/repos/acme/svc/pulls/10/reviews":
            return httpx.Response(200, json=[])
        if path == "/repos/acme/svc/issues":
            since_val = request.url.params.get("since")
            seen_issue_since.append(since_val)
            items = [
                {
                    "number": 10,
                    "title": "Modernize Kubernetes ingress",
                    "body": "Alice proposed Envoy on GCP.",
                    "state": "open",
                    "updated_at": "2024-02-15T10:00:00Z",
                    "user": {"login": "Alice"},
                    "comments": 0,
                    "pull_request": {},
                    "html_url": "https://github.com/acme/svc/pull/10",
                }
            ]
            items = [it for it in items if not since_val or it["updated_at"] >= since_val]
            return httpx.Response(200, json=items)

        if path == "/repos/acme/svc/commits":
            if commits_fail["enabled"]:
                return httpx.Response(500, json={"message": "commit endpoint failure"})
            since_val = request.url.params.get("since")
            until_val = request.url.params.get("until")
            seen_commit_params.append((since_val, until_val))
            filtered = [
                c for c in all_commits
                if (not since_val or c["commit"]["author"]["date"] >= since_val)
                and (not until_val or c["commit"]["author"]["date"] <= until_val)
            ]
            return httpx.Response(200, json=filtered)
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    gh = GitHubConnector(
        token="ghp_sep",
        repos=["acme/svc"],
        max_retries=0,
        sleep_fn=lambda _: None,
        transport=httpx.MockTransport(gh_handler),
    )
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"github": gh})

    # 1. Pre-2.1C legacy cursor migrates safely to independent #issues & #commits; failed commits never block #issues
    mgr.state_store.update("github", {"target_cursors": {"acme/svc": "2024-01-01T00:00:00Z"}})
    commits_fail["enabled"] = True
    s1 = mgr.sync_connector("github", graph_store=store, limit=10, extraction_mode="heuristic")
    assert s1["target_cursors_after"]["acme/svc#issues"] == "2024-02-15T10:00:00Z"
    assert "acme/svc#commits" not in s1["target_cursors_after"]
    assert s1["target_cursors_after"]["acme/svc"] == "2024-01-01T00:00:00Z"
    assert "acme/svc#commits" in s1["target_errors"]

    # 2. Recover commits with limit=3 (1 inclusive boundary PR + 2 commits) -> #commits_until backfills older commits cleanly!
    commits_fail["enabled"] = False
    s2 = mgr.sync_connector("github", graph_store=store, limit=3, extraction_mode="heuristic")
    # First commit query inherited legacy 2024-01-01T00:00:00Z (NOT #issues' 2024-02-15)
    assert seen_commit_params[-1][0] == "2024-01-01T00:00:00Z"
    assert s2["target_cursors_after"]["acme/svc#commits_until"] == "2024-04-03T10:00:00Z"
    assert "acme/svc#commits" not in s2["target_cursors_after"]

    # Complete backfill
    s3 = mgr.sync_connector("github", graph_store=store, limit=5, extraction_mode="heuristic")
    assert "acme/svc#commits_until" not in s3["target_cursors_after"]
    assert s3["target_cursors_after"]["acme/svc#commits"] == "2024-04-04T10:00:00Z"
    assert s3["target_cursors_after"]["acme/svc#issues"] == "2024-02-15T10:00:00Z"
    assert s3["target_cursors_after"]["acme/svc"] == "2024-02-15T10:00:00Z"
    for prefix in ("111", "222", "333", "444"):
        assert f"github-acme-svc-commit-cccc{prefix}" in store.get_seen_id_hashes()

    # 3. Ingestion failure on a new PR holds #issues while letting a new commit advance #commits cleanly
    real_extract = ingestion_service.extract_structured_record

    def _fail_pr_only(record_dict, **kwargs):
        if record_dict.get("id") == "github-acme-svc-pr-11":
            raise RuntimeError("simulated PR extraction failure")
        return real_extract(record_dict, **kwargs)

    monkeypatch.setattr(ingestion_service, "extract_structured_record", _fail_pr_only)

    def gh_mixed_fail_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/repos/acme/svc/pulls/11/reviews":
            return httpx.Response(200, json=[])
        if request.url.path == "/repos/acme/svc/issues":
            return httpx.Response(
                200,
                json=[
                    {
                        "number": 11,
                        "title": "Failing PR",
                        "body": "Bob proposed AWS removal.",
                        "state": "open",
                        "updated_at": "2024-05-01T10:00:00Z",
                        "user": {"login": "Bob"},
                        "comments": 0,
                        "pull_request": {},
                        "html_url": "https://github.com/acme/svc/pull/11",
                    }
                ],
            )
        if request.url.path == "/repos/acme/svc/commits":
            return httpx.Response(
                200,
                json=[
                    {
                        "sha": "cccc5555",
                        "html_url": "https://github.com/acme/svc/commit/cccc5555",
                        "author": {"login": "Alice"},
                        "commit": {"message": "feat: commit 5 on GCP", "author": {"name": "Alice", "date": "2024-05-02T10:00:00Z"}},
                    }
                ],
            )
        return httpx.Response(404)

    mgr.connectors["github"] = GitHubConnector(token="ghp_sep", repos=["acme/svc"], transport=httpx.MockTransport(gh_mixed_fail_handler))
    s4 = mgr.sync_connector("github", graph_store=store, limit=10, extraction_mode="heuristic")
    assert s4["records_failed"] == 1
    assert s4["target_cursors_after"]["acme/svc#commits"] == "2024-05-02T10:00:00Z"
    assert s4["target_cursors_after"]["acme/svc#issues"] == "2024-02-15T10:00:00Z"
    assert "github-acme-svc-commit-cccc555" in store.get_seen_id_hashes()
    assert "github-acme-svc-pr-11" not in store.get_seen_id_hashes()


# ---------------------------------------------------------------------------
# Phase 2.1F Regression Tests: Concurrency Isolation (AUD-ING-01) & Jira Pagination (AUD-ING-02)
# ---------------------------------------------------------------------------


def test_connector_fetch_sync_result_concurrency_isolation():
    """Simultaneous fetch_sync_result calls on the same connector keep failure/truncation/cursor metadata isolated."""
    barrier = threading.Barrier(2, timeout=3.0)

    def gh_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/repos/acme/alpha/issues":
            barrier.wait()
            return httpx.Response(
                200,
                json=[
                    {
                        "number": 1,
                        "title": "Alpha issue",
                        "body": "Alice proposed GCP migration.",
                        "state": "open",
                        "updated_at": "2024-03-01T10:00:00Z",
                        "user": {"login": "Alice"},
                        "comments": 0,
                        "html_url": "https://github.com/acme/alpha/issues/1",
                    }
                ],
            )
        if path == "/repos/acme/alpha/commits":
            return httpx.Response(
                200,
                json=[
                    {
                        "sha": "aaaa1111",
                        "html_url": "https://github.com/acme/alpha/commit/aaaa1111",
                        "author": {"login": "Alice"},
                        "commit": {"message": "feat: alpha 1", "author": {"name": "Alice", "date": "2024-03-02T10:00:00Z"}},
                    },
                    {
                        "sha": "aaaa2222",
                        "html_url": "https://github.com/acme/alpha/commit/aaaa2222",
                        "author": {"login": "Alice"},
                        "commit": {"message": "feat: alpha 2", "author": {"name": "Alice", "date": "2024-03-03T10:00:00Z"}},
                    },
                ],
            )
        if path == "/repos/acme/broken/issues":
            return httpx.Response(500, json={"message": "server boom"})
        if path == "/repos/acme/broken/commits":
            return httpx.Response(200, json=[])
        if path == "/repos/acme/beta/issues":
            barrier.wait()
            return httpx.Response(
                200,
                json=[
                    {
                        "number": 2,
                        "title": "Beta issue",
                        "body": "Bob fixed latency.",
                        "state": "closed",
                        "updated_at": "2024-04-01T10:00:00Z",
                        "user": {"login": "Bob"},
                        "comments": 0,
                        "html_url": "https://github.com/acme/beta/issues/2",
                    }
                ],
            )
        if path == "/repos/acme/beta/commits":
            return httpx.Response(200, json=[])
        return httpx.Response(404)

    gh = GitHubConnector(token="ghp_conc", max_retries=0, transport=httpx.MockTransport(gh_handler))

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(gh.fetch_sync_result, targets=["acme/alpha", "acme/broken"], limit=3)
        f2 = pool.submit(gh.fetch_sync_result, targets=["acme/beta"], limit=10)
        res1 = f1.result(timeout=5.0)
        res2 = f2.result(timeout=5.0)

    # Invocation 1 saw failure on broken and commits truncation on alpha; invocation 2 saw clean beta
    assert "acme/broken#issues" in res1.failed_targets
    assert "acme/alpha#issues" in res1.target_cursors
    assert "acme/beta#issues" not in res1.target_cursors

    assert res2.failed_targets == {}
    assert res2.truncated_targets == frozenset()
    assert res2.target_cursors["acme/beta#issues"] == "2024-04-01T10:00:00Z"
    assert res2.summary_cursor == "2024-04-01T10:00:00Z"
    assert "acme/broken#issues" not in res2.failed_targets
    assert "acme/alpha#issues" not in res2.target_cursors


def test_slack_and_jira_concurrent_fetch_sync_result_isolation():
    """Concurrent fetch_sync_result calls on SlackConnector and JiraConnector stay isolated."""
    slack_barrier = threading.Barrier(2, timeout=3.0)

    def slack_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.split("/")[-1]
        if path == "auth.test":
            return httpx.Response(200, json={"ok": True, "team": "Acme", "url": "https://acme.slack.com"})
        if path == "users.info":
            return httpx.Response(200, json={"ok": True, "user": {"profile": {"real_name": "Engineer"}}})
        if path == "conversations.history":
            ch = request.url.params.get("channel")
            if ch in {"C1", "C3"}:
                slack_barrier.wait()
            if ch == "C1":
                return httpx.Response(
                    200,
                    json={
                        "ok": True,
                        "has_more": True,
                        "response_metadata": {"next_cursor": "more"},
                        "messages": [{"ts": "1700000100.000100", "user": "U1", "text": "C1 msg"}],
                    },
                )
            if ch == "C2":
                return httpx.Response(500, json={"ok": False, "error": "boom"})
            if ch == "C3":
                return httpx.Response(
                    200,
                    json={
                        "ok": True,
                        "has_more": False,
                        "messages": [{"ts": "1700000200.000100", "user": "U1", "text": "C3 msg"}],
                    },
                )
        return httpx.Response(404)

    slack = SlackConnector(bot_token="xoxb-conc", max_retries=0, transport=httpx.MockTransport(slack_handler))
    with ThreadPoolExecutor(max_workers=2) as pool:
        sf1 = pool.submit(slack.fetch_sync_result, targets=["C2", "C1"], limit=1)
        sf2 = pool.submit(slack.fetch_sync_result, targets=["C3"], limit=10)
        sres1 = sf1.result(timeout=5.0)
        sres2 = sf2.result(timeout=5.0)

    assert "C2" in sres1.failed_targets
    assert "C1" in sres1.truncated_targets
    assert sres2.failed_targets == {}
    assert sres2.truncated_targets == frozenset()
    assert sres2.target_cursors == {"C3": "1700000200.000100"}
    assert sres2.summary_cursor == "1700000200.000100"

    jira_barrier = threading.Barrier(2, timeout=3.0)

    def jira_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            jql = request.url.params.get("jql", "")
            if 'project IN ("A")' in jql:
                jira_barrier.wait()
                return httpx.Response(
                    200,
                    json={
                        "isLast": True,
                        "issues": [
                            {
                                "key": "A-1",
                                "fields": {
                                    "summary": "Project A",
                                    "updated": "2024-05-01T10:00:00.000+0000",
                                    "created": "2024-05-01T09:00:00.000+0000",
                                },
                            }
                        ],
                    },
                )
            if 'project IN ("BROKEN")' in jql:
                return httpx.Response(500, json={"errorMessages": ["jira error"]})
            if 'project IN ("B")' in jql:
                jira_barrier.wait()
                return httpx.Response(
                    200,
                    json={
                        "isLast": True,
                        "issues": [
                            {
                                "key": "B-1",
                                "fields": {
                                    "summary": "Project B",
                                    "updated": "2024-06-01T10:00:00.000+0000",
                                    "created": "2024-06-01T09:00:00.000+0000",
                                },
                            }
                        ],
                    },
                )
        return httpx.Response(404)

    jira = JiraConnector(
        base_url="https://acme.atlassian.net",
        email="eng@acme.com",
        api_token="jira-conc",
        max_retries=0,
        transport=httpx.MockTransport(jira_handler),
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        jf1 = pool.submit(jira.fetch_sync_result, targets=["A", "BROKEN"], limit=10)
        jf2 = pool.submit(jira.fetch_sync_result, targets=["B"], limit=10)
        jres1 = jf1.result(timeout=5.0)
        jres2 = jf2.result(timeout=5.0)

    assert "BROKEN" in jres1.failed_targets
    assert "A" in jres1.target_cursors
    assert jres2.failed_targets == {}
    assert jres2.target_cursors == {"B": "2024-06-01T10:00:00Z"}
    assert jres2.summary_cursor == "2024-06-01T10:00:00Z"


def test_connector_manager_concurrent_disjoint_syncs_and_failure_isolation(tmp_path):
    """Same-provider syncs with disjoint targets run concurrently, advance independent cursors, and do not cross-contaminate errors."""
    fetch_barrier = threading.Barrier(2, timeout=3.0)
    beta_committed = threading.Event()

    def gh_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/repos/acme/alpha/issues":
            fetch_barrier.wait()
            # Ensure beta commits first so alpha's finalization tests latest-state merge preservation
            assert beta_committed.wait(timeout=3.0)
            return httpx.Response(500, json={"message": "alpha issues unavailable"})
        if path == "/repos/acme/alpha/commits":
            return httpx.Response(
                200,
                json=[
                    {
                        "sha": "aa110000",
                        "html_url": "https://github.com/acme/alpha/commit/aa110000",
                        "author": {"login": "Alice"},
                        "commit": {"message": "feat: alpha commit", "author": {"name": "Alice", "date": "2024-05-01T10:00:00Z"}},
                    }
                ],
            )
        if path == "/repos/acme/beta/issues":
            fetch_barrier.wait()
            return httpx.Response(
                200,
                json=[
                    {
                        "number": 7,
                        "title": "Beta adoption",
                        "body": "Bob approved GCP rollout.",
                        "state": "closed",
                        "updated_at": "2024-06-01T10:00:00Z",
                        "user": {"login": "Bob"},
                        "comments": 0,
                        "html_url": "https://github.com/acme/beta/issues/7",
                    }
                ],
            )
        if path == "/repos/acme/beta/commits":
            return httpx.Response(
                200,
                json=[
                    {
                        "sha": "bb220000",
                        "html_url": "https://github.com/acme/beta/commit/bb220000",
                        "author": {"login": "Bob"},
                        "commit": {"message": "feat: beta commit", "author": {"name": "Bob", "date": "2024-06-02T10:00:00Z"}},
                    }
                ],
            )
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    gh = GitHubConnector(
        token="ghp_mgr_conc",
        repos=["acme/alpha", "acme/beta"],
        max_retries=0,
        transport=httpx.MockTransport(gh_handler),
    )
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"github": gh})
    mgr.state_store.update(
        "github",
        {
            "cursor": "2024-01-01T00:00:00Z",
            "target_cursors": {
                "acme/alpha#issues": "2024-01-01T00:00:00Z",
                "acme/beta#issues": "2024-01-01T00:00:00Z",
            },
        },
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_beta = pool.submit(
            mgr.sync_connector,
            "github",
            graph_store=store,
            targets=["acme/beta"],
            extraction_mode="heuristic",
        )
        f_alpha = pool.submit(
            mgr.sync_connector,
            "github",
            graph_store=store,
            targets=["acme/alpha"],
            extraction_mode="heuristic",
        )
        out_beta = f_beta.result(timeout=5.0)
        beta_committed.set()
        out_alpha = f_alpha.result(timeout=5.0)

    # Beta succeeded cleanly with zero error contamination from alpha
    assert out_beta["target_errors"] == {}
    assert out_beta["target_cursors_after"]["acme/beta#issues"] == "2024-06-01T10:00:00Z"
    assert out_beta["target_cursors_after"]["acme/beta#commits"] == "2024-06-02T10:00:00Z"

    # Alpha held its failed #issues cursor without clobbering beta's persisted cursors
    assert list(out_alpha["target_errors"].keys()) == ["acme/alpha#issues"]
    persisted = mgr.state_store.get("github")
    assert persisted["target_cursors"]["acme/alpha#issues"] == "2024-01-01T00:00:00Z"
    assert persisted["target_cursors"]["acme/alpha#commits"] == "2024-05-01T10:00:00Z"
    assert persisted["target_cursors"]["acme/beta#issues"] == "2024-06-01T10:00:00Z"
    assert persisted["target_cursors"]["acme/beta#commits"] == "2024-06-02T10:00:00Z"
    assert persisted["cursor"] == "2024-06-02T10:00:00Z"


def test_connector_manager_serializes_overlapping_targets_allows_providers_and_releases_on_error(tmp_path):
    """Overlapping targets serialize cleanly, distinct providers run in parallel, and exceptions always release locks."""
    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))

    # 1. Overlapping target serialization & exception lock-release using deterministic Conditions/Events
    timeline: list[str] = []
    t1_in_fetch = threading.Event()
    t1_release = threading.Event()
    coordinator_cond = threading.Condition()
    raise_on_first = {"flag": False}

    class _ControlledSlackStub:
        provider = "slack"

        def fetch_sync_result(self, *, since=None, targets=None, limit=100, target_cursors=None):
            from app.connectors.base import ConnectorFetchResult

            timeline.append(f"enter:{targets}")
            if not t1_in_fetch.is_set():
                t1_in_fetch.set()
                assert t1_release.wait(timeout=3.0)
                timeline.append(f"exit:{targets}")
                if raise_on_first["flag"]:
                    raise RuntimeError("boom inside sync")
            else:
                timeline.append(f"exit:{targets}")
            ch = (targets or ["C1"])[0]
            return ConnectorFetchResult(
                records=[],
                summary_cursor="1700000900.000100",
                target_cursors={ch: "1700000900.000100"},
                warnings=[],
            )

    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"slack": _ControlledSlackStub()})  # type: ignore[dict-item]

    # Wait until the coordinator sees 1 active waiter before releasing Thread 1 (zero time.sleep)
    orig_acquire = mgr._sync_coordinator.acquire
    waiter_state = {"waiting": False}

    from contextlib import contextmanager

    @contextmanager
    def _instrumented_acquire(provider: str, targets: list[str] | None):
        with mgr._sync_coordinator._cond:
            norm = frozenset(str(t).strip() for t in (targets or []) if str(t).strip())
            is_wild = not norm
            if mgr._sync_coordinator._has_conflict(provider, norm, is_wild):
                with coordinator_cond:
                    waiter_state["waiting"] = True
                    coordinator_cond.notify_all()
        with orig_acquire(provider, targets) as scoped:
            yield scoped

    mgr._sync_coordinator.acquire = _instrumented_acquire  # type: ignore[method-assign]

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(mgr.sync_connector, "slack", graph_store=store, targets=["C1"])
        assert t1_in_fetch.wait(timeout=3.0)
        f2 = pool.submit(mgr.sync_connector, "slack", graph_store=store, targets=["C1"])
        with coordinator_cond:
            assert coordinator_cond.wait_for(lambda: waiter_state["waiting"], timeout=3.0)
        # Thread 2 is confirmed blocked waiting inside coordinator -> now let Thread 1 exit
        t1_release.set()
        f1.result(timeout=3.0)
        f2.result(timeout=3.0)

    assert timeline == ["enter:['C1']", "exit:['C1']", "enter:['C1']", "exit:['C1']"]

    # Reset and prove an unexpected RuntimeError still releases the target lock
    timeline.clear()
    t1_in_fetch.clear()
    t1_release.clear()
    waiter_state["waiting"] = False
    raise_on_first["flag"] = True

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_err = pool.submit(mgr.sync_connector, "slack", graph_store=store, targets=["C1"])
        assert t1_in_fetch.wait(timeout=3.0)
        f_next = pool.submit(mgr.sync_connector, "slack", graph_store=store, targets=None)
        with coordinator_cond:
            assert coordinator_cond.wait_for(lambda: waiter_state["waiting"], timeout=3.0)
        t1_release.set()
        with pytest.raises(RuntimeError, match="boom inside sync"):
            f_err.result(timeout=3.0)
        res_after = f_next.result(timeout=3.0)

    assert res_after["target_cursors_after"]["C1"] == "1700000900.000100"

    # 2. Unrelated providers run concurrently even when both use wildcard targets=None
    provider_barrier = threading.Barrier(2, timeout=3.0)

    class _BarrierProviderStub:
        def __init__(self, provider: str):
            self.provider = provider

        def fetch_sync_result(self, *, since=None, targets=None, limit=100, target_cursors=None):
            from app.connectors.base import ConnectorFetchResult

            provider_barrier.wait()
            return ConnectorFetchResult(records=[], summary_cursor="2024-07-01T00:00:00Z", target_cursors={})

    mgr2 = ConnectorManager(
        storage_dir=str(tmp_path / "m2"),
        connectors={
            "slack": _BarrierProviderStub("slack"),  # type: ignore[dict-item]
            "github": _BarrierProviderStub("github"),  # type: ignore[dict-item]
        },
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        p1 = pool.submit(mgr2.sync_connector, "slack", graph_store=store, targets=None)
        p2 = pool.submit(mgr2.sync_connector, "github", graph_store=store, targets=None)
        assert p1.result(timeout=3.0)["provider"] == "slack"
        assert p2.result(timeout=3.0)["provider"] == "github"


def test_jira_cloud_search_jql_initial_request_omits_start_at_and_paginates_by_token():
    """Jira Cloud /rest/api/3/search/jql must omit startAt=0 initially and paginate via nextPageToken."""
    seen_calls: list[dict[str, str]] = []

    def cloud_jql_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            # Simulate Atlassian Cloud rejecting unsupported startAt on /search/jql
            if "startAt" in request.url.params:
                return httpx.Response(400, json={"errorMessages": ["Unsupported parameter: startAt"]})
            seen_calls.append(dict(request.url.params))
            tok = request.url.params.get("nextPageToken")
            if tok is None:
                return httpx.Response(
                    200,
                    json={
                        "isLast": False,
                        "nextPageToken": "tok-page-2",
                        "issues": [
                            {
                                "key": "CLD-1",
                                "fields": {
                                    "summary": "Cloud issue 1",
                                    "updated": "2024-03-01T10:00:00.000+0000",
                                    "created": "2024-03-01T09:00:00.000+0000",
                                },
                            },
                            {
                                "key": "CLD-2",
                                "fields": {
                                    "summary": "Cloud issue 2",
                                    "updated": "2024-03-02T10:00:00.000+0000",
                                    "created": "2024-03-02T09:00:00.000+0000",
                                },
                            },
                        ],
                    },
                )
            if tok == "tok-page-2":
                return httpx.Response(
                    200,
                    json={
                        "isLast": False,
                        "nextPageToken": "tok-page-3",
                        "issues": [
                            # Overlapping issue CLD-2 must deduplicate cleanly
                            {
                                "key": "CLD-2",
                                "fields": {
                                    "summary": "Cloud issue 2 dup",
                                    "updated": "2024-03-02T10:00:00.000+0000",
                                    "created": "2024-03-02T09:00:00.000+0000",
                                },
                            },
                            {
                                "key": "CLD-3",
                                "fields": {
                                    "summary": "Cloud issue 3",
                                    "updated": "2024-03-03T10:00:00.000+0000",
                                    "created": "2024-03-03T09:00:00.000+0000",
                                    "reporter": None,
                                    "assignee": None,
                                    "description": None,
                                    "labels": None,
                                },
                            },
                        ],
                    },
                )
            if tok == "tok-page-3":
                return httpx.Response(
                    200,
                    json={
                        "isLast": True,
                        "issues": [
                            {
                                "key": "CLD-4",
                                "fields": {
                                    "summary": "Cloud issue 4 final",
                                    "updated": "2024-03-04T10:00:00.000+0000",
                                    "created": "2024-03-04T09:00:00.000+0000",
                                },
                            }
                        ],
                    },
                )
        return httpx.Response(404)

    jira = JiraConnector(
        base_url="https://acme.atlassian.net",
        email="eng@acme.com",
        api_token="jira-cloud-tok",
        project_keys=["CLD"],
        max_retries=0,
        transport=httpx.MockTransport(cloud_jql_handler),
    )
    res = jira.fetch_sync_result(limit=20)
    assert len(seen_calls) == 3
    assert "startAt" not in seen_calls[0]
    assert "nextPageToken" not in seen_calls[0]
    assert seen_calls[1].get("nextPageToken") == "tok-page-2"
    assert seen_calls[2].get("nextPageToken") == "tok-page-3"
    assert [r["issue_key"] for r in res.records] == ["CLD-1", "CLD-2", "CLD-3", "CLD-4"]
    assert res.target_cursors == {"CLD": "2024-03-04T10:00:00Z"}
    assert res.summary_cursor == "2024-03-04T10:00:00Z"


def test_jira_search_jql_edge_cases_and_v2_fallback(tmp_path):
    """Covers empty pages, single Cloud page without isLast, HTTP 404 v2 offset fallback, and page-2 failure cursor hold."""
    # 1. Single Cloud page with omitted isLast/nextPageToken/total/startAt stops after 1 call without sending startAt
    single_calls = {"count": 0}

    def single_page_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            single_calls["count"] += 1
            assert "startAt" not in request.url.params
            return httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "key": "ONE-1",
                            "fields": {
                                "summary": "Only issue",
                                "updated": "2024-04-01T12:00:00.000+0000",
                                "created": "2024-04-01T11:00:00.000+0000",
                            },
                        }
                    ]
                },
            )
        return httpx.Response(404)

    jira_single = JiraConnector(
        base_url="https://acme.atlassian.net",
        email="eng@acme.com",
        api_token="tok",
        project_keys=["ONE"],
        max_retries=0,
        transport=httpx.MockTransport(single_page_handler),
    )
    one_res = jira_single.fetch_sync_result(limit=1)
    assert single_calls["count"] == 1
    assert len(one_res.records) == 1

    # 2. Empty first page returns cleanly after 1 call
    empty_calls = {"count": 0}

    def empty_handler(request: httpx.Request) -> httpx.Response:
        empty_calls["count"] += 1
        assert "startAt" not in request.url.params
        return httpx.Response(200, json={"isLast": True, "issues": []})

    jira_empty = JiraConnector(
        base_url="https://acme.atlassian.net",
        email="eng@acme.com",
        api_token="tok",
        project_keys=["EMP"],
        max_retries=0,
        transport=httpx.MockTransport(empty_handler),
    )
    emp_res = jira_empty.fetch_sync_result(since="2024-01-01T00:00:00Z")
    assert empty_calls["count"] == 1
    assert emp_res.records == []
    assert emp_res.summary_cursor == "2024-01-01T00:00:00Z"

    # 3. HTTP 404 on /rest/api/3/search/jql falls back to /rest/api/2/search with offset pagination
    fallback_paths: list[tuple[str, str | None]] = []

    def v2_fallback_handler(request: httpx.Request) -> httpx.Response:
        fallback_paths.append((request.url.path, request.url.params.get("startAt")))
        if request.url.path == "/rest/api/3/search/jql":
            return httpx.Response(404, json={"message": "Not Found"})
        if request.url.path == "/rest/api/2/search":
            start = int(request.url.params.get("startAt", "0"))
            if start == 0:
                return httpx.Response(
                    200,
                    json={
                        "startAt": 0,
                        "maxResults": 1,
                        "total": 2,
                        "issues": [
                            {
                                "key": "LEG-1",
                                "fields": {
                                    "summary": "Legacy v2 1",
                                    "updated": "2024-05-01T10:00:00.000+0000",
                                    "created": "2024-05-01T09:00:00.000+0000",
                                },
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "startAt": 1,
                    "maxResults": 1,
                    "total": 2,
                    "issues": [
                        {
                            "key": "LEG-2",
                            "fields": {
                                "summary": "Legacy v2 2",
                                "updated": "2024-05-02T10:00:00.000+0000",
                                "created": "2024-05-02T09:00:00.000+0000",
                            },
                        }
                    ],
                },
            )
        return httpx.Response(404)

    jira_v2 = JiraConnector(
        base_url="https://jira.internal",
        email="eng@acme.com",
        api_token="tok",
        project_keys=["LEG"],
        max_retries=0,
        transport=httpx.MockTransport(v2_fallback_handler),
    )
    v2_res = jira_v2.fetch_sync_result(limit=10)
    assert fallback_paths == [
        ("/rest/api/3/search/jql", None),
        ("/rest/api/2/search", "0"),
        ("/rest/api/2/search", "1"),
    ]
    assert [r["issue_key"] for r in v2_res.records] == ["LEG-1", "LEG-2"]

    # 4. Mid-pagination failure on page 2 holds cursor via ConnectorManager
    def fail_page2_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rest/api/3/search/jql":
            if request.url.params.get("nextPageToken") == "page2":
                return httpx.Response(500, json={"errorMessages": ["page 2 failure"]})
            return httpx.Response(
                200,
                json={
                    "isLast": False,
                    "nextPageToken": "page2",
                    "issues": [
                        {
                            "key": "ERR-1",
                            "fields": {
                                "summary": "Partial page 1",
                                "updated": "2024-07-01T10:00:00.000+0000",
                                "created": "2024-07-01T09:00:00.000+0000",
                            },
                        }
                    ],
                },
            )
        return httpx.Response(404)

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    jira_err = JiraConnector(
        base_url="https://acme.atlassian.net",
        email="eng@acme.com",
        api_token="tok",
        project_keys=["ERR"],
        max_retries=0,
        transport=httpx.MockTransport(fail_page2_handler),
    )
    mgr = ConnectorManager(storage_dir=str(tmp_path), connectors={"jira": jira_err})
    mgr.state_store.update("jira", {"cursor": "2024-01-01T00:00:00Z", "target_cursors": {"ERR": "2024-01-01T00:00:00Z"}})
    with pytest.raises(ConnectorError, match="HTTP 500"):
        mgr.sync_connector("jira", graph_store=store)
    held = mgr.state_store.get("jira")
    assert held["target_cursors"]["ERR"] == "2024-01-01T00:00:00Z"
    assert held["cursor"] == "2024-01-01T00:00:00Z"
