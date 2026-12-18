from __future__ import annotations

import json
import os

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
