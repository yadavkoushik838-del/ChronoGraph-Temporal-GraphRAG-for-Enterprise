from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from app.config import settings
from app.connectors.base import (
    BaseConnector,
    ConnectorAuthError,
    ConnectorError,
    ConnectorFetchResult,
    format_utc_cursor,
    parse_utc_datetime,
)


_NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')


class GitHubConnector(BaseConnector):
    """GitHub REST API connector for issues, pull requests, PR reviews, comments, and commits."""

    provider = "github"

    def __init__(
        self,
        token: str | None = None,
        repos: list[str] | None = None,
        api_url: str | None = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self.token = (token if token is not None else settings.github_token).strip()
        self.api_url = (api_url or settings.github_api_url or "https://api.github.com").rstrip("/")
        if repos is not None:
            self.repos = [r.strip() for r in repos if r.strip()]
        else:
            self.repos = [r.strip() for r in settings.github_repos.split(",") if r.strip()]

    def is_configured(self) -> bool:
        return bool(self.token and self.repos)

    def get_status(self, state: dict[str, Any] | None = None) -> dict[str, Any]:
        st = state or {}
        return {
            "provider": self.provider,
            "configured": self.is_configured(),
            "api_url": self.api_url,
            "repos_configured": self.repos,
            "token_configured": bool(self.token),
            "last_sync_at": st.get("last_sync_at"),
            "cursor": st.get("cursor"),
            "target_cursors": st.get("target_cursors") or {},
            "last_error": st.get("last_error"),
        }

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def test_connection(self) -> dict[str, Any]:
        if not self.token:
            return {"ok": False, "provider": self.provider, "error": "GITHUB_TOKEN is not configured."}
        try:
            with self._build_client(headers=self._headers()) as client:
                resp = self._request_with_retry(
                    client, "GET", f"{self.api_url}/user", secrets_to_redact=(self.token,)
                )
                user = resp.json()
            return {
                "ok": True,
                "provider": self.provider,
                "login": user.get("login"),
                "repos": self.repos,
            }
        except ConnectorError as exc:
            return {"ok": False, "provider": self.provider, "error": str(exc)}

    def _get_paginated_with_status(
        self,
        client: Any,
        url: str,
        params: dict[str, Any] | None,
        max_items: int,
    ) -> tuple[list[dict[str, Any]], bool, str | None]:
        results: list[dict[str, Any]] = []
        next_url: str | None = url
        next_params = params
        seen_urls: set[str] = set()

        while next_url and len(results) < max_items:
            if next_url in seen_urls and next_params is None:
                return results[:max_items], False, f"GitHub pagination link repeated ({next_url}); stopping loop."
            seen_urls.add(next_url)

            resp = self._request_with_retry(
                client, "GET", next_url, params=next_params, secrets_to_redact=(self.token,)
            )
            page_items = resp.json()
            if not isinstance(page_items, list):
                raise ConnectorError(f"GitHub API returned non-list payload for {next_url}")
            if not page_items:
                next_url = None
                break

            results.extend(page_items)
            link_header = resp.headers.get("Link", "")
            match = _NEXT_LINK_RE.search(link_header)
            next_url = match.group(1) if match else None
            next_params = None  # next_url already carries query params

        truncated = len(results) > max_items or bool(next_url and len(results) >= max_items)
        return results[:max_items], truncated, None

    def _get_paginated(
        self,
        client: Any,
        url: str,
        params: dict[str, Any] | None,
        max_items: int,
    ) -> list[dict[str, Any]]:
        items, _truncated, _warn = self._get_paginated_with_status(client, url, params, max_items)
        return items

    @staticmethod
    def _max_dt(a: datetime | None, b: datetime | None) -> datetime | None:
        if a is None:
            return b
        if b is None:
            return a
        return b if b > a else a

    @staticmethod
    def _min_dt(a: datetime | None, b: datetime | None) -> datetime | None:
        if a is None:
            return b
        if b is None:
            return a
        return b if b < a else a

    @staticmethod
    def _parse_dt_safe(raw: str | None) -> datetime | None:
        if not raw:
            return None
        try:
            return parse_utc_datetime(raw)
        except ValueError:
            return None

    def _fetch_sync_result_impl(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> ConnectorFetchResult:
        if not self.token:
            raise ConnectorAuthError("GITHUB_TOKEN is not configured.")
        repo_list = [r.strip() for r in (targets or self.repos) if r.strip()]
        if not repo_list:
            raise ConnectorError("No GitHub repositories configured in GITHUB_REPOS (expected owner/repo).")

        warnings: list[str] = []
        records: list[dict[str, Any]] = []
        per_repo_cursors: dict[str, str] = dict(target_cursors or {})
        failed_targets: dict[str, str] = {}
        truncated_targets: set[str] = set()
        global_since_dt = self._parse_dt_safe(since)
        max_dt: datetime | None = global_since_dt

        with self._build_client(headers=self._headers()) as client:
            for idx, repo in enumerate(repo_list):
                if len(records) >= limit:
                    break
                remaining_global = limit - len(records)
                remaining_repos = max(1, len(repo_list) - idx)
                repo_quota = max(2, remaining_global // remaining_repos)
                issue_budget = max(1, repo_quota if len(repo_list) == 1 else (repo_quota // 2 + repo_quota % 2))

                issues_key = f"{repo}#issues"
                commits_key = f"{repo}#commits"
                commits_until_key = f"{repo}#commits_until"
                commits_pending_max_key = f"{repo}#commits_pending_max"

                has_stream_keys = (
                    issues_key in per_repo_cursors
                    or commits_key in per_repo_cursors
                    or commits_until_key in per_repo_cursors
                )
                repo_legacy_val = per_repo_cursors.get(repo)
                issues_legacy = (
                    repo_legacy_val
                    if (
                        not has_stream_keys
                        or (repo_legacy_val is not None and repo_legacy_val != per_repo_cursors.get(commits_key))
                    )
                    else None
                )
                commits_legacy = (
                    repo_legacy_val
                    if (
                        not has_stream_keys
                        or (repo_legacy_val is not None and repo_legacy_val != per_repo_cursors.get(issues_key))
                    )
                    else None
                )

                issues_since = since if since is not None else (
                    per_repo_cursors.get(issues_key) if issues_key in per_repo_cursors else issues_legacy
                )
                commits_since = since if since is not None else (
                    per_repo_cursors.get(commits_key) if commits_key in per_repo_cursors else commits_legacy
                )
                commits_until = None if since is not None else per_repo_cursors.get(commits_until_key)
                commits_pending_max = None if since is not None else per_repo_cursors.get(commits_pending_max_key)

                issues_since_dt = self._parse_dt_safe(issues_since)
                commits_since_dt = self._parse_dt_safe(commits_since)
                commits_until_dt = self._parse_dt_safe(commits_until)
                commits_pending_max_dt = self._parse_dt_safe(commits_pending_max)

                issues_max_dt: datetime | None = issues_since_dt
                issues_had_error = False
                repo_issue_records: list[dict[str, Any]] = []

                # 1. Issues & Pull Requests (sorted updated ASC with independent #issues watermark)
                try:
                    issue_params: dict[str, Any] = {
                        "state": "all",
                        "sort": "updated",
                        "direction": "asc",
                        "per_page": min(50, issue_budget),
                    }
                    if issues_since:
                        issue_params["since"] = issues_since

                    issues, _issues_trunc, issue_loop_warn = self._get_paginated_with_status(
                        client,
                        f"{self.api_url}/repos/{repo}/issues",
                        issue_params,
                        max_items=issue_budget,
                    )
                    if issue_loop_warn:
                        warnings.append(issue_loop_warn)
                        issues_had_error = True
                        failed_targets[issues_key] = issue_loop_warn

                    for item in issues:
                        if len(records) + len(repo_issue_records) >= limit:
                            break
                        number = item.get("number")
                        is_pr = "pull_request" in item
                        kind = "pull_request" if is_pr else "issue"
                        raw_ts = str(item.get("updated_at") or item.get("created_at") or "")
                        item_dt = self._parse_dt_safe(raw_ts)
                        norm_ts = format_utc_cursor(item_dt) if item_dt else raw_ts
                        author = (item.get("user") or {}).get("login")
                        labels = [lbl.get("name") for lbl in (item.get("labels") or []) if lbl.get("name")]
                        body_parts = [str(item.get("body") or "").strip()]

                        if int(item.get("comments") or 0) > 0:
                            try:
                                comments = self._get_paginated(
                                    client,
                                    f"{self.api_url}/repos/{repo}/issues/{number}/comments",
                                    {"per_page": 50},
                                    max_items=100,
                                )
                                for c in comments:
                                    c_author = (c.get("user") or {}).get("login") or "reviewer"
                                    c_body = str(c.get("body") or "").strip()
                                    if c_body:
                                        body_parts.append(f"{c_author} commented: {c_body}")
                            except ConnectorAuthError:
                                raise
                            except ConnectorError as exc:
                                err_msg = f"Comments fetch failed for {repo}#{number}: {exc}"
                                warnings.append(err_msg)
                                if "HTTP 404" not in str(exc):
                                    issues_had_error = True
                                    failed_targets[issues_key] = err_msg

                        if is_pr:
                            try:
                                reviews = self._get_paginated(
                                    client,
                                    f"{self.api_url}/repos/{repo}/pulls/{number}/reviews",
                                    {"per_page": 50},
                                    max_items=100,
                                )
                                for rev in reviews:
                                    r_author = (rev.get("user") or {}).get("login") or "reviewer"
                                    r_state = rev.get("state") or "REVIEWED"
                                    r_body = str(rev.get("body") or "").strip()
                                    body_parts.append(
                                        f"{r_author} review [{r_state}]: {r_body}"
                                        if r_body
                                        else f"{r_author} review [{r_state}]"
                                    )
                            except ConnectorAuthError:
                                raise
                            except ConnectorError as exc:
                                err_msg = f"PR reviews fetch failed for {repo}#{number}: {exc}"
                                warnings.append(err_msg)
                                if "HTTP 404" not in str(exc):
                                    issues_had_error = True
                                    failed_targets[issues_key] = err_msg

                        combined_body = "\n".join(p for p in body_parts if p) or str(item.get("title") or "")
                        repo_slug = repo.replace("/", "-")
                        rec_id = f"github-{repo_slug}-{'pr' if is_pr else 'issue'}-{number}"
                        rec: dict[str, Any] = {
                            "id": rec_id,
                            "source": "github",
                            "kind": kind,
                            "repository": repo,
                            "author": author,
                            "timestamp": norm_ts,
                            "title": item.get("title"),
                            "body": combined_body,
                            "state": item.get("state"),
                            "labels": labels,
                            "html_url": item.get("html_url"),
                            "synthetic": False,
                        }
                        if is_pr:
                            rec["pr_number"] = number
                            rec["pull_request"] = item.get("pull_request")
                        else:
                            rec["issue_number"] = number
                        repo_issue_records.append(rec)
                        issues_max_dt = self._max_dt(issues_max_dt, item_dt)
                except ConnectorAuthError:
                    raise
                except ConnectorError as exc:
                    warnings.append(f"GitHub issues sync failed for {repo}: {exc}")
                    issues_had_error = True
                    failed_targets[issues_key] = str(exc)

                records.extend(repo_issue_records)
                if not issues_had_error and issues_max_dt is not None:
                    if issues_since_dt is None or issues_max_dt > issues_since_dt:
                        per_repo_cursors[issues_key] = format_utc_cursor(issues_max_dt)

                # 2. Commits (reverse-chronological newest-first with independent #commits & backfill watermarks)
                commit_budget = max(
                    0,
                    min(
                        limit - len(records),
                        repo_quota if len(repo_list) == 1 else max(1, repo_quota - len(repo_issue_records)),
                    ),
                )
                commits_had_error = False
                commits_truncated = False
                commit_batch_max_dt: datetime | None = None
                commit_batch_min_dt: datetime | None = None
                repo_commit_records: list[dict[str, Any]] = []

                if commit_budget > 0:
                    try:
                        commit_params: dict[str, Any] = {"per_page": min(50, max(10, commit_budget))}
                        if commits_since:
                            commit_params["since"] = commits_since
                        if commits_until:
                            commit_params["until"] = commits_until

                        next_c_url: str | None = f"{self.api_url}/repos/{repo}/commits"
                        next_c_params: dict[str, Any] | None = commit_params
                        seen_c_urls: set[str] = set()

                        while next_c_url and len(repo_commit_records) < commit_budget:
                            if next_c_url in seen_c_urls and next_c_params is None:
                                warn_msg = f"GitHub pagination link repeated ({next_c_url}); stopping loop."
                                warnings.append(warn_msg)
                                commits_had_error = True
                                failed_targets[commits_key] = warn_msg
                                break
                            seen_c_urls.add(next_c_url)

                            resp = self._request_with_retry(
                                client,
                                "GET",
                                next_c_url,
                                params=next_c_params,
                                secrets_to_redact=(self.token,),
                            )
                            page_commits = resp.json()
                            if not isinstance(page_commits, list):
                                raise ConnectorError(f"GitHub API returned non-list commits payload for {repo}")
                            if not page_commits:
                                next_c_url = None
                                break

                            link_header = resp.headers.get("Link", "")
                            match = _NEXT_LINK_RE.search(link_header)
                            next_c_url = match.group(1) if match else None
                            next_c_params = None

                            for c_idx, c_item in enumerate(page_commits):
                                if not isinstance(c_item, dict):
                                    continue
                                sha = str(c_item.get("sha") or "")
                                commit_meta = c_item.get("commit") or {}
                                c_author_meta = commit_meta.get("author") or {}
                                raw_c_ts = str(c_author_meta.get("date") or "")
                                c_dt = self._parse_dt_safe(raw_c_ts)
                                norm_c_ts = format_utc_cursor(c_dt) if c_dt else raw_c_ts
                                c_author = (c_item.get("author") or {}).get("login") or c_author_meta.get("name")
                                msg = str(commit_meta.get("message") or "").strip()
                                if not sha or not msg:
                                    continue
                                if commits_until_dt is not None and c_dt is not None and c_dt >= commits_until_dt:
                                    continue
                                if commits_since_dt is not None and c_dt is not None and c_dt < commits_since_dt:
                                    continue

                                repo_slug = repo.replace("/", "-")
                                repo_commit_records.append(
                                    {
                                        "id": f"github-{repo_slug}-commit-{sha[:7]}",
                                        "source": "github",
                                        "kind": "commit",
                                        "sha": sha,
                                        "repository": repo,
                                        "author": c_author,
                                        "timestamp": norm_c_ts,
                                        "message": msg,
                                        "html_url": c_item.get("html_url"),
                                        "synthetic": False,
                                    }
                                )
                                commit_batch_max_dt = self._max_dt(commit_batch_max_dt, c_dt)
                                commit_batch_min_dt = self._min_dt(commit_batch_min_dt, c_dt)

                                if len(repo_commit_records) >= commit_budget or len(records) + len(repo_commit_records) >= limit:
                                    has_rem_in_page = any(
                                        isinstance(rem, dict)
                                        and str(rem.get("sha") or "")
                                        and str(((rem.get("commit") or {}).get("message") or "")).strip()
                                        and not (
                                            commits_until_dt is not None
                                            and (rdt := self._parse_dt_safe(str((((rem.get("commit") or {}).get("author") or {}).get("date") or "")))) is not None
                                            and rdt >= commits_until_dt
                                        )
                                        for rem in page_commits[c_idx + 1 :]
                                    )
                                    if has_rem_in_page or next_c_url is not None:
                                        commits_truncated = True
                                    break
                            if commits_truncated:
                                break
                    except ConnectorAuthError:
                        raise
                    except ConnectorError as exc:
                        warnings.append(f"GitHub commits sync failed for {repo}: {exc}")
                        commits_had_error = True
                        failed_targets[commits_key] = str(exc)

                    records.extend(repo_commit_records)

                    if not commits_had_error:
                        if commits_truncated:
                            truncated_targets.add(commits_key)
                            if commit_batch_min_dt is not None:
                                per_repo_cursors[commits_until_key] = format_utc_cursor(commit_batch_min_dt)
                            pending_max = self._max_dt(commits_pending_max_dt, commit_batch_max_dt)
                            if pending_max is not None:
                                per_repo_cursors[commits_pending_max_key] = format_utc_cursor(pending_max)
                        else:
                            per_repo_cursors.pop(commits_until_key, None)
                            per_repo_cursors.pop(commits_pending_max_key, None)
                            completed_commits_dt = self._max_dt(
                                commits_since_dt,
                                self._max_dt(commits_pending_max_dt, commit_batch_max_dt),
                            )
                            if completed_commits_dt is not None:
                                per_repo_cursors[commits_key] = format_utc_cursor(completed_commits_dt)

                # Update legacy repo summary key only when neither stream failed or truncated
                if not issues_had_error and not commits_had_error and not commits_truncated:
                    final_issues_dt = self._parse_dt_safe(per_repo_cursors.get(issues_key))
                    final_commits_dt = self._parse_dt_safe(per_repo_cursors.get(commits_key))
                    if final_issues_dt and final_commits_dt:
                        per_repo_cursors[repo] = format_utc_cursor(min(final_issues_dt, final_commits_dt))
                    elif final_issues_dt:
                        per_repo_cursors[repo] = format_utc_cursor(final_issues_dt)
                    elif final_commits_dt:
                        per_repo_cursors[repo] = format_utc_cursor(final_commits_dt)

                    repo_max = self._max_dt(final_issues_dt, final_commits_dt)
                    max_dt = self._max_dt(max_dt, repo_max)

        if failed_targets and not records:
            raise ConnectorError("; ".join(failed_targets.values()))

        summary_cursor = format_utc_cursor(max_dt) if (max_dt is not None and not failed_targets and not truncated_targets) else since
        return ConnectorFetchResult(
            records=records[:limit],
            summary_cursor=summary_cursor,
            target_cursors=per_repo_cursors,
            warnings=warnings,
            failed_targets=failed_targets,
            truncated_targets=frozenset(truncated_targets),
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
