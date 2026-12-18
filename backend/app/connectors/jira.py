from __future__ import annotations

import re
import threading
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from app.config import settings
from app.connectors.base import (
    BaseConnector,
    ConnectorAuthError,
    ConnectorError,
    ConnectorFetchResult,
    format_utc_cursor,
    parse_utc_datetime,
)


_VALID_JIRA_PROJECT_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


def _safe_int(val: Any, *, default: int = 0) -> int:
    if isinstance(val, bool) or val is None:
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _safe_optional_int(val: Any) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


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
        jql_timezone: str | None = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self.base_url = (base_url if base_url is not None else settings.jira_base_url).strip().rstrip("/")
        self.email = (email if email is not None else settings.jira_email).strip()
        self.api_token = (api_token if api_token is not None else settings.jira_api_token).strip()
        self._tz_lock = threading.Lock()
        self.jql_timezone = (jql_timezone or "UTC").strip() or "UTC"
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
            with self._tz_lock:
                if isinstance(me, dict) and isinstance(me.get("timeZone"), str) and me["timeZone"].strip():
                    self.jql_timezone = me["timeZone"].strip()
                active_tz = self.jql_timezone
            return {
                "ok": True,
                "provider": self.provider,
                "account": me.get("displayName") or me.get("emailAddress") or me.get("name"),
                "projects": self.project_keys,
                "timezone": active_tz,
            }
        except ConnectorError as exc:
            return {"ok": False, "provider": self.provider, "error": str(exc)}

    def _format_jql_since(self, raw_since: str) -> tuple[datetime, str]:
        """Parse any supported timestamp into UTC and format floored minute boundary in JQL timezone."""
        try:
            utc_dt = parse_utc_datetime(raw_since)
        except ValueError as exc:
            raise ConnectorError(f"Invalid Jira since timestamp {raw_since!r}: {exc}") from exc

        with self._tz_lock:
            tz_name = self.jql_timezone
        try:
            target_tz: Any = ZoneInfo(tz_name) if tz_name.upper() != "UTC" else timezone.utc
        except Exception:
            target_tz = timezone.utc

        local_dt = utc_dt.astimezone(target_tz)
        # Jira JQL accepts "YYYY-MM-DD HH:mm"; floor to minute boundary so sub-minute records are
        # returned and then filtered cleanly at full UTC precision client-side.
        floored = local_dt.replace(second=0, microsecond=0)
        return utc_dt, floored.strftime("%Y-%m-%d %H:%M")

    def _fetch_all_comments(
        self,
        client: Any,
        issue_key: str,
        use_v2: bool,
        initial_comments: list[dict[str, Any]],
        total_comments: int,
    ) -> tuple[list[dict[str, Any]], str | None]:
        if total_comments <= len(initial_comments):
            return initial_comments, None
        collected = list(initial_comments)
        start_at = len(collected)
        prefix = "/rest/api/2" if use_v2 else "/rest/api/3"
        seen_offsets: set[int] = set()
        while start_at < total_comments:
            if start_at in seen_offsets:
                return collected, f"Repeated comment offset {start_at} for {issue_key}"
            seen_offsets.add(start_at)
            try:
                resp = self._request_with_retry(
                    client,
                    "GET",
                    f"{self.base_url}{prefix}/issue/{issue_key}/comment",
                    params={"startAt": start_at, "maxResults": 100},
                    secrets_to_redact=(self.api_token,),
                )
            except ConnectorAuthError:
                raise
            except ConnectorError as exc:
                return collected, f"Comment pagination failed for {issue_key}: {exc}"
            data = resp.json()
            if not isinstance(data, dict):
                return collected, f"Malformed comment payload for {issue_key}"
            page_comments = data.get("comments") or []
            if not isinstance(page_comments, list) or not page_comments:
                break
            collected.extend(page_comments)
            start_at += len(page_comments)
        return collected, None

    def _fetch_sync_result_impl(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> ConnectorFetchResult:
        if not self.is_configured():
            raise ConnectorAuthError("JIRA_BASE_URL and JIRA_API_TOKEN are not configured.")

        projects = [p.strip() for p in (targets or self.project_keys) if p.strip()]
        for proj in projects:
            if not _VALID_JIRA_PROJECT_RE.match(proj):
                raise ConnectorError(f"Invalid Jira project key: {proj!r}")

        project_scopes: list[str | None] = list(projects) if projects else [None]
        warnings: list[str] = []
        records: list[dict[str, Any]] = []
        per_project_cursors: dict[str, str] = dict(target_cursors or {})
        failed_targets: dict[str, str] = {}
        global_since_dt: datetime | None = parse_utc_datetime(since) if since else None
        max_dt: datetime | None = global_since_dt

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
                scope_key = scope_proj or "__all__"

                jql_clauses: list[str] = []
                if scope_proj:
                    jql_clauses.append(f'project IN ("{scope_proj}")')
                proj_since_dt: datetime | None = None
                if proj_since:
                    proj_since_dt, jql_date = self._format_jql_since(proj_since)
                    jql_clauses.append(f'updated >= "{jql_date}"')
                jql = (" AND ".join(jql_clauses) + " ") if jql_clauses else ""
                jql += "ORDER BY updated ASC"

                start_at = 0
                next_page_token: str | None = None
                use_offset_param = False
                used_v2_endpoint = False
                fetched_for_scope = 0
                seen_page_tokens: set[str] = set()
                seen_offsets: set[int] = {0}
                seen_issue_keys: set[str] = set()
                scope_records: list[dict[str, Any]] = []
                scope_max_dt: datetime | None = proj_since_dt
                scope_had_error = False

                try:
                    while len(records) + len(scope_records) < limit and fetched_for_scope < scope_budget:
                        page_size = min(50, scope_budget - fetched_for_scope, limit - len(records) - len(scope_records))
                        params: dict[str, Any] = {
                            "jql": jql,
                            "maxResults": page_size,
                            "expand": "changelog",
                            "fields": "summary,description,created,updated,reporter,assignee,issuetype,status,priority,labels,comment",
                        }
                        if next_page_token and not used_v2_endpoint:
                            params["nextPageToken"] = next_page_token
                        elif use_offset_param:
                            params["startAt"] = start_at

                        used_v2 = used_v2_endpoint
                        if used_v2_endpoint:
                            params["startAt"] = start_at
                            resp = self._request_with_retry(
                                client,
                                "GET",
                                f"{self.base_url}/rest/api/2/search",
                                params=params,
                                secrets_to_redact=(self.api_token,),
                            )
                        else:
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
                                    used_v2_endpoint = True
                                    use_offset_param = True
                                    v2_params = {k: v for k, v in params.items() if k != "nextPageToken"}
                                    v2_params["startAt"] = start_at
                                    resp = self._request_with_retry(
                                        client,
                                        "GET",
                                        f"{self.base_url}/rest/api/2/search",
                                        params=v2_params,
                                        secrets_to_redact=(self.api_token,),
                                    )
                                else:
                                    raise

                        data = resp.json()
                        if not isinstance(data, dict):
                            raise ConnectorError("Jira API returned non-object search response.")

                        issues = data.get("issues")
                        if issues is None:
                            issues = []
                        if not isinstance(issues, list):
                            raise ConnectorError("Jira API returned malformed 'issues' field.")
                        if not issues:
                            break

                        page_keys = [
                            str(item.get("key") or "")
                            for item in issues
                            if isinstance(item, dict) and item.get("key")
                        ]
                        if page_keys and all(k in seen_issue_keys for k in page_keys):
                            msg = f"Jira pagination returned duplicate page for {scope_key}; stopping loop."
                            warnings.append(msg)
                            scope_had_error = True
                            failed_targets[scope_key] = msg
                            break

                        for issue in issues:
                            if not isinstance(issue, dict):
                                continue
                            key = str(issue.get("key") or "")
                            if key:
                                if key in seen_issue_keys:
                                    continue
                                seen_issue_keys.add(key)
                            fields = issue.get("fields") or {}
                            if not isinstance(fields, dict):
                                continue
                            raw_ts = str(fields.get("updated") or fields.get("created") or "")
                            issue_dt: datetime | None = None
                            if raw_ts:
                                try:
                                    issue_dt = parse_utc_datetime(raw_ts)
                                except ValueError:
                                    issue_dt = None

                            if proj_since_dt is not None and issue_dt is not None and issue_dt < proj_since_dt:
                                continue

                            summary = str(fields.get("summary") or "").strip()
                            desc = _extract_adf_text(fields.get("description"))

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
                            total_comments = _safe_int(comment_block.get("total"), default=len(raw_comments))
                            all_comments, comment_err = self._fetch_all_comments(
                                client,
                                key,
                                used_v2,
                                raw_comments,
                                total_comments,
                            )
                            if comment_err:
                                warnings.append(comment_err)
                                scope_had_error = True
                                failed_targets[scope_key] = comment_err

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
                            norm_ts = format_utc_cursor(issue_dt) if issue_dt else raw_ts
                            scope_records.append(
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
                                    "timestamp": norm_ts,
                                    "original_timestamp": raw_ts,
                                    "summary": summary,
                                    "description": desc,
                                    "comments": formatted_comments,
                                    "transitions": transitions,
                                    "self": f"{self.base_url}/browse/{key}",
                                    "synthetic": False,
                                }
                            )
                            fetched_for_scope += 1
                            if issue_dt is not None and (scope_max_dt is None or issue_dt > scope_max_dt):
                                scope_max_dt = issue_dt
                            if len(records) + len(scope_records) >= limit or fetched_for_scope >= scope_budget:
                                break

                        is_last_raw = data.get("isLast")
                        if is_last_raw is True:
                            break

                        raw_token = data.get("nextPageToken")
                        if isinstance(raw_token, str) and raw_token.strip():
                            if raw_token in seen_page_tokens:
                                msg = f"Jira nextPageToken repeated for {scope_key}; stopping loop."
                                warnings.append(msg)
                                scope_had_error = True
                                failed_targets[scope_key] = msg
                                break
                            seen_page_tokens.add(raw_token)
                            next_page_token = raw_token
                            continue

                        next_page_token = None
                        resp_start = _safe_int(data.get("startAt"), default=start_at)
                        next_start = resp_start + len(issues)
                        total = _safe_optional_int(data.get("total"))
                        resp_max = _safe_optional_int(data.get("maxResults"))

                        if next_start <= start_at or next_start in seen_offsets:
                            msg = f"Jira offset pagination stalled at startAt={resp_start} for {scope_key}; stopping loop."
                            warnings.append(msg)
                            scope_had_error = True
                            failed_targets[scope_key] = msg
                            break

                        if total is not None:
                            if next_start >= total:
                                break
                            use_offset_param = True
                            seen_offsets.add(next_start)
                            start_at = next_start
                            continue

                        if is_last_raw is False:
                            use_offset_param = True
                            seen_offsets.add(next_start)
                            start_at = next_start
                            continue

                        if not used_v2 and "startAt" not in data:
                            break

                        expected_page = min(page_size, resp_max) if (resp_max is not None and resp_max > 0) else page_size
                        if len(issues) < expected_page:
                            break
                        use_offset_param = True
                        seen_offsets.add(next_start)
                        start_at = next_start
                except ConnectorAuthError:
                    raise
                except ConnectorError as exc:
                    if len(project_scopes) == 1:
                        raise
                    warnings.append(f"Jira sync failed for {scope_key}: {exc}")
                    failed_targets[scope_key] = str(exc)
                    scope_had_error = True

                records.extend(scope_records)
                if not scope_had_error and scope_max_dt is not None:
                    if proj_since_dt is None or scope_max_dt > proj_since_dt:
                        if scope_proj:
                            per_project_cursors[scope_proj] = format_utc_cursor(scope_max_dt)
                    if max_dt is None or scope_max_dt > max_dt:
                        max_dt = scope_max_dt

        if failed_targets and not records and len(failed_targets) >= len(project_scopes):
            raise ConnectorError("; ".join(failed_targets.values()))

        summary_cursor = format_utc_cursor(max_dt) if (max_dt is not None and not failed_targets) else since
        return ConnectorFetchResult(
            records=records[:limit],
            summary_cursor=summary_cursor,
            target_cursors=per_project_cursors,
            warnings=warnings,
            failed_targets=failed_targets,
            truncated_targets=frozenset(),
        )

    def fetch_sync_result(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> ConnectorFetchResult:
        """Fetch records and return immutable invocation-scoped cursor/error metadata."""
        return self._fetch_sync_result_impl(
            since=since,
            targets=targets,
            limit=limit,
            target_cursors=target_cursors,
        )

    def fetch_records(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, list[str]]:
        result = self._fetch_sync_result_impl(
            since=since,
            targets=targets,
            limit=limit,
            target_cursors=target_cursors,
        )
        self._update_legacy_metadata(
            target_cursors=result.target_cursors,
            failed_targets=result.failed_targets,
            truncated_targets=result.truncated_targets,
        )
        return result.records, result.summary_cursor, result.warnings

    def fetch_with_target_cursors(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, dict[str, str], list[str]]:
        result = self._fetch_sync_result_impl(
            since=since,
            targets=targets,
            limit=limit,
            target_cursors=target_cursors,
        )
        self._update_legacy_metadata(
            target_cursors=result.target_cursors,
            failed_targets=result.failed_targets,
            truncated_targets=result.truncated_targets,
        )
        return result.records, result.summary_cursor, dict(result.target_cursors), result.warnings
