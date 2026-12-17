from __future__ import annotations

import re
from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorAuthError, ConnectorError


_VALID_JIRA_PROJECT_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


def _extract_adf_text(node: Any) -> str:
    """Recursively extract plain text from Atlassian Document Format (ADF) or string."""
    if isinstance(node, str):
        return node
    if isinstance(node, dict):
        parts: list[str] = []
        if node.get("type") == "text" and isinstance(node.get("text"), str):
            parts.append(node["text"])
        for child in node.get("content") or []:
            txt = _extract_adf_text(child)
            if txt:
                parts.append(txt)
        return " ".join(parts).strip()
    if isinstance(node, list):
        return " ".join(_extract_adf_text(item) for item in node if item).strip()
    return ""


class JiraConnector(BaseConnector):
    """Jira Cloud / Data Center REST API connector with JQL pagination, comments, and changelog transitions."""

    provider = "jira"

    def __init__(
        self,
        base_url: str | None = None,
        email: str | None = None,
        api_token: str | None = None,
        project_keys: list[str] | None = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self.base_url = (base_url if base_url is not None else settings.jira_base_url).strip().rstrip("/")
        self.email = (email if email is not None else settings.jira_email).strip()
        self.api_token = (api_token if api_token is not None else settings.jira_api_token).strip()
        if project_keys is not None:
            self.project_keys = [p.strip() for p in project_keys if p.strip()]
        else:
            self.project_keys = [p.strip() for p in settings.jira_project_keys.split(",") if p.strip()]

    def is_configured(self) -> bool:
        return bool(self.base_url and self.api_token)

    def get_status(self, state: dict[str, Any] | None = None) -> dict[str, Any]:
        st = state or {}
        return {
            "provider": self.provider,
            "configured": self.is_configured(),
            "base_url": self.base_url or None,
            "email": self.email or None,
            "projects_configured": self.project_keys,
            "token_configured": bool(self.api_token),
            "last_sync_at": st.get("last_sync_at"),
            "cursor": st.get("cursor"),
            "target_cursors": st.get("target_cursors") or {},
            "last_error": st.get("last_error"),
        }

    def _client_kwargs(self) -> dict[str, Any]:
        if self.email:
            return {"auth": (self.email, self.api_token), "headers": {"Accept": "application/json"}}
        return {
            "headers": {
                "Authorization": f"Bearer {self.api_token}",
                "Accept": "application/json",
            }
        }

    def test_connection(self) -> dict[str, Any]:
        if not self.is_configured():
            return {
                "ok": False,
                "provider": self.provider,
                "error": "JIRA_BASE_URL and JIRA_API_TOKEN are required.",
            }
        try:
            with self._build_client(**self._client_kwargs()) as client:
                resp = self._request_with_retry(
                    client,
                    "GET",
                    f"{self.base_url}/rest/api/3/myself",
                    secrets_to_redact=(self.api_token,),
                )
                me = resp.json()
            return {
                "ok": True,
                "provider": self.provider,
                "account": me.get("displayName") or me.get("emailAddress") or me.get("name"),
                "projects": self.project_keys,
            }
        except ConnectorError as exc:
            return {"ok": False, "provider": self.provider, "error": str(exc)}

    def _fetch_all_comments(
        self,
        client: Any,
        issue_key: str,
        use_v2: bool,
        initial_comments: list[dict[str, Any]],
        total_comments: int,
    ) -> list[dict[str, Any]]:
        if total_comments <= len(initial_comments):
            return initial_comments
        collected = list(initial_comments)
        start_at = len(collected)
        prefix = "/rest/api/2" if use_v2 else "/rest/api/3"
        while start_at < total_comments:
            try:
                resp = self._request_with_retry(
                    client,
                    "GET",
                    f"{self.base_url}{prefix}/issue/{issue_key}/comment",
                    params={"startAt": start_at, "maxResults": 100},
                    secrets_to_redact=(self.api_token,),
                )
            except ConnectorError:
                break
            data = resp.json()
            page_comments = data.get("comments") or []
            if not page_comments:
                break
            collected.extend(page_comments)
            start_at += len(page_comments)
        return collected

    def fetch_records(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, list[str]]:
        if not self.is_configured():
            raise ConnectorAuthError("JIRA_BASE_URL and JIRA_API_TOKEN are not configured.")

        projects = [p.strip() for p in (targets or self.project_keys) if p.strip()]
        for proj in projects:
            if not _VALID_JIRA_PROJECT_RE.match(proj):
                raise ConnectorError(f"Invalid Jira project key: {proj!r}")

        project_scopes: list[str | None] = list(projects) if projects else [None]
        warnings: list[str] = []
        records: list[dict[str, Any]] = []
        max_ts = since
        per_project_cursors: dict[str, str] = dict(target_cursors or {})

        with self._build_client(**self._client_kwargs()) as client:
            for scope_idx, scope_proj in enumerate(project_scopes):
                if len(records) >= limit:
                    break
                remaining = limit - len(records)
                remaining_scopes = max(1, len(project_scopes) - scope_idx)
                scope_budget = max(1, remaining // remaining_scopes) if len(project_scopes) > 1 else remaining
                proj_since = (
                    since
                    if since is not None
                    else (per_project_cursors.get(scope_proj) if scope_proj else None)
                )
                proj_max_ts = proj_since

                jql_clauses: list[str] = []
                if scope_proj:
                    jql_clauses.append(f'project IN ("{scope_proj}")')
                if proj_since:
                    # Jira JQL accepts "YYYY-MM-DD HH:mm"
                    jql_date = proj_since[:16].replace("T", " ")
                    jql_clauses.append(f'updated >= "{jql_date}"')
                jql = (" AND ".join(jql_clauses) + " ") if jql_clauses else ""
                jql += "ORDER BY updated ASC"

                start_at = 0
                next_page_token: str | None = None
                fetched_for_scope = 0

                while len(records) < limit and fetched_for_scope < scope_budget:
                    params: dict[str, Any] = {
                        "jql": jql,
                        "maxResults": min(50, scope_budget - fetched_for_scope, limit - len(records)),
                        "expand": "changelog",
                        "fields": "summary,description,created,updated,reporter,assignee,issuetype,status,priority,labels,comment",
                    }
                    if next_page_token:
                        params["nextPageToken"] = next_page_token
                    else:
                        params["startAt"] = start_at

                    used_v2 = False
                    try:
                        resp = self._request_with_retry(
                            client,
                            "GET",
                            f"{self.base_url}/rest/api/3/search/jql",
                            params=params,
                            secrets_to_redact=(self.api_token,),
                        )
                    except ConnectorError as exc:
                        if "HTTP 404" in str(exc) or "HTTP 410" in str(exc):
                            used_v2 = True
                            resp = self._request_with_retry(
                                client,
                                "GET",
                                f"{self.base_url}/rest/api/2/search",
                                params=params,
                                secrets_to_redact=(self.api_token,),
                            )
                        else:
                            raise

                    data = resp.json()
                    issues = data.get("issues") or []
                    if not issues:
                        break

                    for issue in issues:
                        key = str(issue.get("key") or "")
                        fields = issue.get("fields") or {}
                        summary = str(fields.get("summary") or "").strip()
                        desc = _extract_adf_text(fields.get("description"))
                        ts = str(fields.get("updated") or fields.get("created") or "")

                        # Extract changelog status transitions
                        transitions: list[str] = []
                        histories = (issue.get("changelog") or {}).get("histories") or []
                        for hist in histories:
                            h_author = (hist.get("author") or {}).get("displayName") or "User"
                            for item in hist.get("items") or []:
                                if item.get("field") == "status":
                                    transitions.append(
                                        f"{h_author} transitioned status from {item.get('fromString')} to {item.get('toString')}"
                                    )

                        comment_block = fields.get("comment") or {}
                        raw_comments = comment_block.get("comments") or []
                        total_comments = int(comment_block.get("total") or len(raw_comments))
                        all_comments = self._fetch_all_comments(
                            client,
                            key,
                            used_v2,
                            raw_comments,
                            total_comments,
                        )
                        formatted_comments = []
                        for c in all_comments:
                            c_body = _extract_adf_text(c.get("body"))
                            if c_body:
                                c_author = (c.get("author") or {}).get("displayName") or "Commenter"
                                formatted_comments.append({"author": c_author, "body": c_body})

                        if transitions:
                            desc = f"{desc} {' '.join(transitions)}".strip()

                        reporter = (fields.get("reporter") or {}).get("displayName")
                        assignee = (fields.get("assignee") or {}).get("displayName")
                        records.append(
                            {
                                "id": key,
                                "source": "jira",
                                "issue_key": key,
                                "issue_type": (fields.get("issuetype") or {}).get("name"),
                                "status": (fields.get("status") or {}).get("name"),
                                "priority": (fields.get("priority") or {}).get("name"),
                                "labels": fields.get("labels") or [],
                                "reporter": reporter,
                                "assignee": assignee,
                                "timestamp": ts,
                                "summary": summary,
                                "description": desc,
                                "comments": formatted_comments,
                                "transitions": transitions,
                                "self": f"{self.base_url}/browse/{key}",
                                "synthetic": False,
                            }
                        )
                        fetched_for_scope += 1
                        if ts and (not proj_max_ts or ts > proj_max_ts):
                            proj_max_ts = ts
                        if ts and (not max_ts or ts > max_ts):
                            max_ts = ts
                        if len(records) >= limit or fetched_for_scope >= scope_budget:
                            break

                    next_page_token = data.get("nextPageToken")
                    if next_page_token:
                        continue
                    total = int(data.get("total") or 0)
                    start_at += len(issues)
                    if start_at >= total or data.get("isLast", True):
                        break

                if scope_proj and proj_max_ts:
                    per_project_cursors[scope_proj] = proj_max_ts

        self.last_target_cursors = per_project_cursors
        return records[:limit], max_ts, warnings

    def fetch_with_target_cursors(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, dict[str, str], list[str]]:
        records, next_cursor, warnings = self.fetch_records(
            since=since,
            targets=targets,
            limit=limit,
            target_cursors=target_cursors,
        )
        return records, next_cursor, dict(self.last_target_cursors), warnings
