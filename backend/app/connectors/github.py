from __future__ import annotations

import re
from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorAuthError, ConnectorError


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

    def _get_paginated(
        self,
        client: Any,
        url: str,
        params: dict[str, Any] | None,
        max_items: int,
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        next_url: str | None = url
        next_params = params

        while next_url and len(results) < max_items:
            resp = self._request_with_retry(
                client, "GET", next_url, params=next_params, secrets_to_redact=(self.token,)
            )
            page_items = resp.json()
            if not isinstance(page_items, list) or not page_items:
                break
            results.extend(page_items)
            link_header = resp.headers.get("Link", "")
            match = _NEXT_LINK_RE.search(link_header)
            next_url = match.group(1) if match else None
            next_params = None  # next_url already carries query params
        return results[:max_items]

    def fetch_records(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
    ) -> tuple[list[dict[str, Any]], str | None, list[str]]:
        if not self.token:
            raise ConnectorAuthError("GITHUB_TOKEN is not configured.")
        repo_list = [r.strip() for r in (targets or self.repos) if r.strip()]
        if not repo_list:
            raise ConnectorError("No GitHub repositories configured in GITHUB_REPOS (expected owner/repo).")

        warnings: list[str] = []
        records: list[dict[str, Any]] = []
        max_ts = since

        with self._build_client(headers=self._headers()) as client:
            for repo in repo_list:
                if len(records) >= limit:
                    break
                per_repo_budget = max(10, (limit - len(records)) // 2)

                # 1. Issues & Pull Requests (GitHub /issues returns both; pull_request key distinguishes PRs)
                issue_params: dict[str, Any] = {
                    "state": "all",
                    "sort": "updated",
                    "direction": "asc",
                    "per_page": min(50, per_repo_budget),
                }
                if since:
                    issue_params["since"] = since

                issues = self._get_paginated(
                    client,
                    f"{self.api_url}/repos/{repo}/issues",
                    issue_params,
                    max_items=per_repo_budget,
                )
                for item in issues:
                    number = item.get("number")
                    is_pr = "pull_request" in item
                    kind = "pull_request" if is_pr else "issue"
                    ts = str(item.get("updated_at") or item.get("created_at") or "")
                    author = (item.get("user") or {}).get("login")
                    labels = [lbl.get("name") for lbl in (item.get("labels") or []) if lbl.get("name")]
                    body_parts = [str(item.get("body") or "").strip()]

                    # Fetch comments
                    if int(item.get("comments") or 0) > 0:
                        try:
                            comments = self._get_paginated(
                                client,
                                f"{self.api_url}/repos/{repo}/issues/{number}/comments",
                                {"per_page": 20},
                                max_items=20,
                            )
                            for c in comments:
                                c_author = (c.get("user") or {}).get("login") or "reviewer"
                                c_body = str(c.get("body") or "").strip()
                                if c_body:
                                    body_parts.append(f"{c_author} commented: {c_body}")
                        except ConnectorError as exc:
                            warnings.append(f"Comments fetch failed for {repo}#{number}: {exc}")

                    # Fetch PR reviews (approvals, change requests / objections)
                    if is_pr:
                        try:
                            reviews = self._get_paginated(
                                client,
                                f"{self.api_url}/repos/{repo}/pulls/{number}/reviews",
                                {"per_page": 20},
                                max_items=20,
                            )
                            for rev in reviews:
                                r_author = (rev.get("user") or {}).get("login") or "reviewer"
                                r_state = rev.get("state") or "REVIEWED"
                                r_body = str(rev.get("body") or "").strip()
                                body_parts.append(
                                    f"{r_author} review [{r_state}]: {r_body}" if r_body else f"{r_author} review [{r_state}]"
                                )
                        except ConnectorError as exc:
                            warnings.append(f"PR reviews fetch failed for {repo}#{number}: {exc}")

                    combined_body = "\n".join(p for p in body_parts if p) or str(item.get("title") or "")
                    repo_slug = repo.replace("/", "-")
                    rec_id = f"github-{repo_slug}-{'pr' if is_pr else 'issue'}-{number}"
                    rec: dict[str, Any] = {
                        "id": rec_id,
                        "source": "github",
                        "kind": kind,
                        "repository": repo,
                        "author": author,
                        "timestamp": ts,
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
                    records.append(rec)
                    if ts and (not max_ts or ts > max_ts):
                        max_ts = ts

                # 2. Commits
                if len(records) < limit:
                    commit_params: dict[str, Any] = {"per_page": min(50, limit - len(records))}
                    if since:
                        commit_params["since"] = since
                    commits = self._get_paginated(
                        client,
                        f"{self.api_url}/repos/{repo}/commits",
                        commit_params,
                        max_items=limit - len(records),
                    )
                    for c_item in commits:
                        sha = str(c_item.get("sha") or "")
                        commit_meta = c_item.get("commit") or {}
                        c_author_meta = commit_meta.get("author") or {}
                        c_ts = str(c_author_meta.get("date") or "")
                        c_author = (c_item.get("author") or {}).get("login") or c_author_meta.get("name")
                        msg = str(commit_meta.get("message") or "").strip()
                        if not sha or not msg:
                            continue
                        repo_slug = repo.replace("/", "-")
                        records.append(
                            {
                                "id": f"github-{repo_slug}-commit-{sha[:7]}",
                                "source": "github",
                                "kind": "commit",
                                "sha": sha,
                                "repository": repo,
                                "author": c_author,
                                "timestamp": c_ts,
                                "message": msg,
                                "html_url": c_item.get("html_url"),
                                "synthetic": False,
                            }
                        )
                        if c_ts and (not max_ts or c_ts > max_ts):
                            max_ts = c_ts

        return records[:limit], max_ts, warnings
