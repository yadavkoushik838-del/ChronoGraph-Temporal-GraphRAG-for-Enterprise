from __future__ import annotations

import re
from abc import ABC, abstractmethod
from typing import Any

from app.ingestion.normalizer import (
    compute_content_hash,
    normalize_timestamp,
    parse_utc_datetime,
    sanitize_text,
)
from app.ingestion.schemas import NormalizedRecord, SupportedSourceType


_REFERENCE_RE = re.compile(
    r"\b(?:slack-\d+|github-(?:pr|commit|issue)-[a-zA-Z0-9]+|jira-\d+|[A-Z]{2,10}-\d+|PR\s*#\d+)\b",
    re.I,
)


def _extract_references(text: str, extra: list[str] | None = None) -> list[str]:
    refs = list(extra or [])
    refs.extend(_REFERENCE_RE.findall(text))
    return list(dict.fromkeys(str(ref).strip() for ref in refs if ref and str(ref).strip()))


def _nested_str(obj: Any, *keys: str) -> str | None:
    cur = obj
    for key in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return str(cur).strip() if cur is not None and str(cur).strip() else None


class BaseSourceAdapter(ABC):
    source_type: SupportedSourceType

    @abstractmethod
    def can_handle(self, raw: dict[str, Any]) -> bool:
        """Return True if this adapter matches the raw payload."""

    @abstractmethod
    def normalize(self, raw: dict[str, Any], index: int) -> NormalizedRecord:
        """Validate and transform a raw dictionary into a NormalizedRecord."""


class SlackAdapter(BaseSourceAdapter):
    source_type: SupportedSourceType = "slack"

    def can_handle(self, raw: dict[str, Any]) -> bool:
        src = str(raw.get("source") or raw.get("source_type") or "").lower()
        return src == "slack" or (
            ("channel" in raw or raw.get("type") == "message")
            and ("ts" in raw or "thread_ts" in raw)
        )

    def normalize(self, raw: dict[str, Any], index: int) -> NormalizedRecord:
        raw_ts = raw.get("timestamp") or raw.get("ts") or raw.get("thread_ts")
        norm_ts = normalize_timestamp(raw_ts)
        text = sanitize_text(raw.get("text") or raw.get("message"))
        author = (
            raw.get("author")
            or _nested_str(raw, "user_profile", "real_name")
            or _nested_str(raw, "user_profile", "display_name")
            or raw.get("user")
        )
        channel = raw.get("channel") or raw.get("channel_name")
        team = raw.get("team")
        ts_ref = raw.get("ts") or raw.get("thread_ts")
        record_id = str(raw.get("id") or (f"slack-{ts_ref}" if ts_ref else f"slack-{index}")).strip()
        if not record_id:
            raise ValueError("Slack record id cannot be empty.")

        source_name = f"Slack ({channel})" if channel else "Slack"
        original_ref = f"{channel or '#slack'}/{ts_ref or record_id}"
        metadata = {
            k: v
            for k, v in {
                "channel": channel,
                "thread_ts": raw.get("thread_ts"),
                "ts": raw.get("ts"),
                "reactions": raw.get("reactions"),
                "permalink": raw.get("permalink"),
            }.items()
            if v is not None
        }
        refs = _extract_references(text, raw.get("references"))
        return NormalizedRecord(
            id=record_id,
            source="slack",
            source_name=source_name,
            original_ref=original_ref,
            timestamp=norm_ts,
            text=text,
            author=str(author).strip() if author else None,
            team=str(team).strip() if team else None,
            title=f"Slack message in {channel}" if channel else "Slack discussion",
            synthetic=bool(raw.get("synthetic", False)),
            references=refs,
            metadata=metadata,
            content_hash=compute_content_hash("slack", norm_ts, text),
        )


class GitHubAdapter(BaseSourceAdapter):
    source_type: SupportedSourceType = "github"

    def can_handle(self, raw: dict[str, Any]) -> bool:
        src = str(raw.get("source") or raw.get("source_type") or "").lower()
        return src == "github" or any(
            k in raw
            for k in ("pr_number", "commit_sha", "sha", "repository", "pull_request", "commit")
        )

    def normalize(self, raw: dict[str, Any], index: int) -> NormalizedRecord:
        # Support both flat ChronoGraph format AND GitHub REST API commit / PR / issue payloads
        raw_ts = (
            raw.get("timestamp")
            or raw.get("merged_at")
            or raw.get("created_at")
            or _nested_str(raw, "commit", "author", "date")
            or _nested_str(raw, "commit", "committer", "date")
        )
        norm_ts = normalize_timestamp(raw_ts)

        title = raw.get("title")
        body = (
            raw.get("body")
            or raw.get("message")
            or _nested_str(raw, "commit", "message")
            or raw.get("text")
        )
        if title and body and str(title).lower() not in str(body).lower():
            combined_text = f"{title}: {body}"
        else:
            combined_text = body or title
        text = sanitize_text(combined_text)

        author_obj = raw.get("author")
        author = (
            author_obj
            if isinstance(author_obj, str)
            else _nested_str(raw, "author", "login")
            or _nested_str(raw, "commit", "author", "name")
            or _nested_str(raw, "user", "login")
            or (raw.get("user") if isinstance(raw.get("user"), str) else None)
        )
        team = raw.get("team")
        repo = (
            raw.get("repo")
            or raw.get("repository")
            or _nested_str(raw, "base", "repo", "full_name")
        )
        pr_number = raw.get("pr_number")
        issue_number = raw.get("issue_number")
        number = raw.get("number")
        if pr_number is None and number is not None and ("pull_request" in raw or raw.get("kind") == "pull_request"):
            pr_number = number
        elif issue_number is None and number is not None and pr_number is None:
            issue_number = number

        sha = raw.get("commit_sha") or raw.get("sha")
        kind = raw.get("kind") or (
            "pull_request"
            if pr_number is not None
            else "issue"
            if issue_number is not None
            else "commit"
            if sha
            else "event"
        )

        default_id = (
            f"github-pr-{pr_number}"
            if pr_number is not None
            else f"github-issue-{issue_number}"
            if issue_number is not None
            else f"github-commit-{str(sha)[:7]}"
            if sha
            else f"github-{index}"
        )
        record_id = str(raw.get("id") or default_id).strip()

        source_name = f"GitHub ({repo})" if repo else "GitHub"
        original_ref = (
            str(raw.get("html_url"))
            if raw.get("html_url")
            else f"{repo or 'github'}#{pr_number}"
            if pr_number is not None
            else f"{repo or 'github'}#issue-{issue_number}"
            if issue_number is not None
            else f"{repo or 'github'}@{str(sha)[:7]}"
            if sha
            else record_id
        )

        metadata = {
            k: v
            for k, v in {
                "kind": kind,
                "repo": repo,
                "pr_number": pr_number,
                "issue_number": issue_number,
                "commit_sha": sha,
                "state": raw.get("state"),
                "labels": raw.get("labels"),
                "html_url": raw.get("html_url"),
            }.items()
            if v is not None
        }
        refs = _extract_references(text, raw.get("references"))
        return NormalizedRecord(
            id=record_id,
            source="github",
            source_name=source_name,
            original_ref=original_ref,
            timestamp=norm_ts,
            text=text,
            author=str(author).strip() if author else None,
            team=str(team).strip() if team else None,
            title=str(title).strip() if title else (f"GitHub {kind} in {repo}" if repo else f"GitHub {kind}"),
            synthetic=bool(raw.get("synthetic", False)),
            references=refs,
            metadata=metadata,
            content_hash=compute_content_hash("github", norm_ts, text),
        )


class JiraAdapter(BaseSourceAdapter):
    source_type: SupportedSourceType = "jira"

    def can_handle(self, raw: dict[str, Any]) -> bool:
        src = str(raw.get("source") or raw.get("source_type") or "").lower()
        return src == "jira" or "issue_key" in raw or "project_key" in raw or (
            "key" in raw and isinstance(raw.get("fields"), dict)
        )

    def normalize(self, raw: dict[str, Any], index: int) -> NormalizedRecord:
        fields = raw.get("fields") if isinstance(raw.get("fields"), dict) else {}
        norm_ts = normalize_timestamp(
            raw.get("timestamp")
            or raw.get("created")
            or raw.get("updated")
            or fields.get("created")
            or fields.get("updated")
        )
        summary = raw.get("summary") or raw.get("title") or fields.get("summary")
        description = raw.get("description") or raw.get("text") or fields.get("description")
        comments = (
            raw.get("comments")
            or ((fields.get("comment") or {}).get("comments") if isinstance(fields.get("comment"), dict) else None)
            or []
        )

        parts: list[str] = []
        if summary and (not description or str(summary).lower() not in str(description).lower()):
            parts.append(str(summary).strip())
        if description:
            parts.append(str(description).strip())
        if isinstance(comments, list):
            for comment in comments:
                if isinstance(comment, dict) and comment.get("body"):
                    c_author = (
                        comment.get("author")
                        if isinstance(comment.get("author"), str)
                        else _nested_str(comment, "author", "displayName") or "Commenter"
                    )
                    parts.append(f"{c_author} commented: {str(comment['body']).strip()}")

        text = sanitize_text(" ".join(parts))
        author = (
            raw.get("author")
            or raw.get("reporter")
            or raw.get("assignee")
            or _nested_str(fields, "reporter", "displayName")
            or _nested_str(fields, "assignee", "displayName")
        )
        team = raw.get("team")
        issue_key = raw.get("issue_key") or raw.get("project_key") or raw.get("key")
        record_id = str(raw.get("id") or issue_key or f"jira-{index}").strip()

        source_name = f"Jira ({issue_key})" if issue_key else "Jira"
        original_ref = str(raw.get("self") or issue_key or record_id)

        metadata = {
            k: v
            for k, v in {
                "issue_key": issue_key,
                "issue_type": raw.get("issue_type") or _nested_str(fields, "issuetype", "name"),
                "status": raw.get("status") or _nested_str(fields, "status", "name"),
                "priority": raw.get("priority") or _nested_str(fields, "priority", "name"),
                "original_timestamp": raw.get("original_timestamp"),
                "comment_count": len(comments) if isinstance(comments, list) else 0,
            }.items()
            if v is not None
        }
        extra_refs = list(raw.get("references") or [])
        if issue_key:
            extra_refs.append(str(issue_key))
        refs = _extract_references(text, extra_refs)
        return NormalizedRecord(
            id=record_id,
            source="jira",
            source_name=source_name,
            original_ref=original_ref,
            timestamp=norm_ts,
            text=text,
            author=str(author).strip() if author else None,
            team=str(team).strip() if team else None,
            title=str(summary).strip() if summary else (f"Jira {issue_key}" if issue_key else "Jira issue"),
            synthetic=bool(raw.get("synthetic", False)),
            references=refs,
            metadata=metadata,
            content_hash=compute_content_hash("jira", norm_ts, text),
        )


class GenericDocumentAdapter(BaseSourceAdapter):
    source_type: SupportedSourceType = "document"

    def can_handle(self, raw: dict[str, Any]) -> bool:
        return True

    def normalize(self, raw: dict[str, Any], index: int) -> NormalizedRecord:
        src_raw = str(raw.get("source") or raw.get("source_type") or "document").lower().strip()
        src: SupportedSourceType = src_raw if src_raw in {"slack", "github", "jira", "document"} else "document"
        norm_ts = normalize_timestamp(raw.get("timestamp") or raw.get("date"))
        text = sanitize_text(raw.get("text") or raw.get("content") or raw.get("body"))
        record_id = str(raw.get("id") or f"{src}-{index}").strip()
        if not record_id:
            raise ValueError("Document record id cannot be empty.")
        refs = _extract_references(text, raw.get("references"))
        doc_title = raw.get("title")
        return NormalizedRecord(
            id=record_id,
            source=src,
            source_name=str(raw.get("source_name") or doc_title or "Enterprise Document"),
            original_ref=str(raw.get("original_ref") or raw.get("url") or record_id),
            timestamp=norm_ts,
            text=text,
            author=raw.get("author"),
            team=raw.get("team"),
            title=doc_title,
            synthetic=bool(raw.get("synthetic", False)),
            references=refs,
            metadata={
                k: v
                for k, v in raw.items()
                if k not in {"id", "source", "source_type", "timestamp", "text", "content", "body"}
            },
            content_hash=compute_content_hash(src, norm_ts, text),
        )


class AdapterRegistry:
    """Extensible source adapter registry for normalizing heterogeneous enterprise logs."""

    def __init__(self, adapters: list[BaseSourceAdapter] | None = None):
        self.adapters: list[BaseSourceAdapter] = adapters or [
            SlackAdapter(),
            GitHubAdapter(),
            JiraAdapter(),
            GenericDocumentAdapter(),
        ]

    def register(self, adapter: BaseSourceAdapter, prepend: bool = True) -> None:
        if prepend:
            self.adapters.insert(0, adapter)
        else:
            self.adapters.append(adapter)

    def normalize(self, raw: dict[str, Any], index: int = 0) -> NormalizedRecord:
        if not isinstance(raw, dict):
            raise ValueError("Each record must be a JSON object.")
        for adapter in self.adapters:
            if adapter.can_handle(raw):
                record = adapter.normalize(raw, index)
                return self._attach_bitemporal_fields(record, raw)
        raise ValueError("No matching adapter found for record.")

    @staticmethod
    def _attach_bitemporal_fields(record: NormalizedRecord, raw: dict[str, Any]) -> NormalizedRecord:
        raw_vf = raw.get("valid_from")
        raw_vt = raw.get("valid_to")
        raw_tx = raw.get("transaction_time") or raw.get("tx_from")
        supersedes = str(raw.get("supersedes_source_id") or raw.get("corrects_source_id") or "").strip() or None
        corr_type_raw = raw.get("correction_type")
        corr_type = (
            corr_type_raw
            if corr_type_raw in {"amendment", "retraction", "state_transition"}
            else ("amendment" if supersedes else None)
        )

        valid_from = (
            normalize_timestamp(raw_vf, preserve_precision=True)
            if raw_vf not in (None, "")
            else record.timestamp
        )
        valid_to = (
            normalize_timestamp(raw_vt, preserve_precision=True)
            if raw_vt not in (None, "")
            else None
        )
        if valid_to is not None and parse_utc_datetime(valid_to) < parse_utc_datetime(valid_from):
            raise ValueError(f"valid_to ({valid_to}) cannot precede valid_from ({valid_from}).")
        tx_time = (
            normalize_timestamp(raw_tx, preserve_precision=True)
            if raw_tx not in (None, "")
            else None
        )

        eff_hash = record.content_hash
        if raw_vf not in (None, "") or raw_vt not in (None, "") or supersedes:
            eff_hash = compute_content_hash(
                record.source,
                f"{record.timestamp}|{valid_from}|{valid_to or ''}|{supersedes or ''}",
                record.text,
            )

        return record.model_copy(
            update={
                "valid_from": valid_from,
                "valid_to": valid_to,
                "transaction_time": tx_time,
                "supersedes_source_id": supersedes,
                "correction_type": corr_type,
                "content_hash": eff_hash,
            }
        )
