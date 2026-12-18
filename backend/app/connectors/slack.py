from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any

from app.config import settings
from app.connectors.base import (
    BaseConnector,
    ConnectorAuthError,
    ConnectorError,
    ConnectorFetchResult,
)


def _slack_ts_decimal(raw_ts: str | None) -> Decimal | None:
    if not raw_ts:
        return None
    try:
        return Decimal(str(raw_ts).strip())
    except (InvalidOperation, ValueError):
        return None


def _max_slack_ts(a: str | None, b: str | None) -> str | None:
    if not a:
        return b
    if not b:
        return a
    da = _slack_ts_decimal(a)
    db = _slack_ts_decimal(b)
    if da is not None and db is not None:
        return b if db > da else a
    return b if b > a else a


def _min_slack_ts(a: str | None, b: str | None) -> str | None:
    if not a:
        return b
    if not b:
        return a
    da = _slack_ts_decimal(a)
    db = _slack_ts_decimal(b)
    if da is not None and db is not None:
        return b if db < da else a
    return b if b < a else a


class SlackConnector(BaseConnector):
    """Slack Web API connector supporting channel listing, incremental history, threads, and user resolution."""

    provider = "slack"
    BASE_URL = "https://slack.com/api"

    def __init__(
        self,
        bot_token: str | None = None,
        workspace_name: str | None = None,
        channel_ids: list[str] | None = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self.bot_token = (bot_token if bot_token is not None else settings.slack_bot_token).strip()
        self.workspace_name = (
            workspace_name if workspace_name is not None else settings.slack_workspace_name
        ).strip()
        if channel_ids is not None:
            self.channel_ids = [c.strip() for c in channel_ids if c.strip()]
        else:
            self.channel_ids = [c.strip() for c in settings.slack_channel_ids.split(",") if c.strip()]

    def is_configured(self) -> bool:
        return bool(self.bot_token)

    def get_status(self, state: dict[str, Any] | None = None) -> dict[str, Any]:
        st = state or {}
        return {
            "provider": self.provider,
            "configured": self.is_configured(),
            "workspace_name": self.workspace_name or None,
            "channels_configured": self.channel_ids,
            "token_configured": bool(self.bot_token),
            "last_sync_at": st.get("last_sync_at"),
            "cursor": st.get("cursor"),
            "target_cursors": st.get("target_cursors") or {},
            "last_error": st.get("last_error"),
        }

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.bot_token}"}

    def _slack_get(self, client: Any, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        resp = self._request_with_retry(
            client,
            "GET",
            f"{self.BASE_URL}/{method}",
            params=params,
            secrets_to_redact=(self.bot_token,),
        )
        data = resp.json()
        if not data.get("ok"):
            err = str(data.get("error") or "unknown_slack_error")
            if err in {"invalid_auth", "token_revoked", "token_expired", "not_authed", "account_inactive"}:
                raise ConnectorAuthError(f"Slack authentication error: {err}")
            raise ConnectorError(f"Slack API error ({method}): {err}")
        return data

    def test_connection(self) -> dict[str, Any]:
        if not self.is_configured():
            return {"ok": False, "provider": self.provider, "error": "SLACK_BOT_TOKEN is not configured."}
        try:
            with self._build_client(headers=self._headers()) as client:
                auth = self._slack_get(client, "auth.test")
            return {
                "ok": True,
                "provider": self.provider,
                "workspace": auth.get("team") or self.workspace_name,
                "bot_user": auth.get("user"),
            }
        except ConnectorError as exc:
            return {"ok": False, "provider": self.provider, "error": str(exc)}

    def _fetch_sync_result_impl(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> ConnectorFetchResult:
        if not self.is_configured():
            raise ConnectorAuthError("SLACK_BOT_TOKEN is not configured.")

        warnings: list[str] = []
        records: list[dict[str, Any]] = []
        max_ts = since
        per_channel_cursors: dict[str, str] = dict(target_cursors or {})
        failed_targets: dict[str, str] = {}
        truncated_targets: set[str] = set()
        user_cache: dict[str, str] = {}

        with self._build_client(headers=self._headers()) as client:
            auth = self._slack_get(client, "auth.test")
            team_name = self.workspace_name or str(auth.get("team") or "Slack Workspace")
            team_url = str(auth.get("url") or "").rstrip("/")

            target_channels = [t.strip() for t in (targets or self.channel_ids) if t.strip()]
            channel_names: dict[str, str] = {}

            if not target_channels:
                cursor: str | None = None
                seen_list_cursors: set[str] = set()
                while len(target_channels) < 100:
                    params: dict[str, Any] = {"types": "public_channel,private_channel", "limit": 50}
                    if cursor:
                        params["cursor"] = cursor
                    listing = self._slack_get(client, "conversations.list", params=params)
                    for ch in listing.get("channels", []):
                        cid = ch.get("id")
                        if cid:
                            target_channels.append(cid)
                            channel_names[cid] = f"#{ch.get('name', cid)}"
                    cursor = ((listing.get("response_metadata") or {}).get("next_cursor") or "").strip() or None
                    if not cursor or cursor in seen_list_cursors:
                        break
                    seen_list_cursors.add(cursor)

            if not target_channels:
                warnings.append("No Slack channels found or configured in SLACK_CHANNEL_IDS.")
                return ConnectorFetchResult(
                    records=[],
                    summary_cursor=since,
                    target_cursors=per_channel_cursors,
                    warnings=warnings,
                )

            def resolve_user(uid: str | None) -> str | None:
                if not uid:
                    return None
                if uid in user_cache:
                    return user_cache[uid]
                try:
                    u_info = self._slack_get(client, "users.info", params={"user": uid})
                    u_obj = u_info.get("user") or {}
                    prof = u_obj.get("profile") or {}
                    name = prof.get("real_name") or prof.get("display_name") or u_obj.get("real_name") or uid
                    user_cache[uid] = str(name)
                except ConnectorAuthError:
                    raise
                except ConnectorError:
                    user_cache[uid] = uid
                return user_cache[uid]

            for ch_id in target_channels:
                if len(records) >= limit:
                    break
                ch_label = channel_names.get(ch_id, ch_id)
                ch_since = since if since is not None else per_channel_cursors.get(ch_id)
                before_key = f"{ch_id}::before"
                pending_max_key = f"{ch_id}::pending_max"
                ch_latest = None if since is not None else per_channel_cursors.get(before_key)
                pending_max = None if since is not None else per_channel_cursors.get(pending_max_key)

                ch_records: list[dict[str, Any]] = []
                batch_max_ts: str | None = None
                batch_min_ts: str | None = None
                hist_cursor: str | None = None
                seen_hist_cursors: set[str] = set()
                empty_pages = 0
                ch_truncated = False
                ch_had_error = False

                try:
                    while len(records) + len(ch_records) < limit:
                        remaining = limit - len(records) - len(ch_records)
                        params = {"channel": ch_id, "limit": min(100, remaining)}
                        if ch_since:
                            params["oldest"] = ch_since
                        if ch_latest:
                            params["latest"] = ch_latest
                            params["inclusive"] = False
                        if hist_cursor:
                            params["cursor"] = hist_cursor

                        history = self._slack_get(client, "conversations.history", params=params)
                        messages = history.get("messages") or []
                        if not isinstance(messages, list):
                            raise ConnectorError(f"Slack history returned malformed messages for {ch_id}")

                        resp_has_more = bool(history.get("has_more"))
                        next_hist_cursor = (
                            str((history.get("response_metadata") or {}).get("next_cursor") or "").strip() or None
                        )

                        if not messages:
                            if resp_has_more and next_hist_cursor and next_hist_cursor not in seen_hist_cursors and empty_pages < 3:
                                empty_pages += 1
                                seen_hist_cursors.add(next_hist_cursor)
                                hist_cursor = next_hist_cursor
                                continue
                            break
                        empty_pages = 0

                        since_dec = _slack_ts_decimal(ch_since)
                        latest_dec = _slack_ts_decimal(ch_latest)

                        for msg_idx, msg in enumerate(messages):
                            if not isinstance(msg, dict):
                                continue
                            if msg.get("subtype") in {"channel_join", "channel_leave"}:
                                continue
                            ts = str(msg.get("ts") or "")
                            text = str(msg.get("text") or "").strip()
                            if not ts or not text:
                                continue

                            ts_dec = _slack_ts_decimal(ts)
                            if since_dec is not None and ts_dec is not None and ts_dec <= since_dec:
                                continue
                            if latest_dec is not None and ts_dec is not None and ts_dec >= latest_dec:
                                continue

                            author = resolve_user(msg.get("user")) or msg.get("username")
                            permalink = (
                                f"{team_url}/archives/{ch_id}/p{ts.replace('.', '')}"
                                if team_url
                                else f"{ch_id}/{ts}"
                            )

                            thread_texts = [text]
                            if int(msg.get("reply_count") or 0) > 0:
                                try:
                                    rep_cursor: str | None = None
                                    seen_rep_cursors: set[str] = set()
                                    page_idx = 0
                                    while True:
                                        rep_params: dict[str, Any] = {"channel": ch_id, "ts": ts, "limit": 100}
                                        if rep_cursor:
                                            rep_params["cursor"] = rep_cursor
                                        replies_resp = self._slack_get(
                                            client,
                                            "conversations.replies",
                                            params=rep_params,
                                        )
                                        rep_msgs = replies_resp.get("messages", [])
                                        sliced = rep_msgs[1:] if page_idx == 0 else rep_msgs
                                        for rep in sliced:
                                            rep_text = str(rep.get("text") or "").strip()
                                            if rep_text:
                                                rep_author = resolve_user(rep.get("user")) or "Reply"
                                                thread_texts.append(f"{rep_author} replied: {rep_text}")
                                        rep_cursor = (
                                            str((replies_resp.get("response_metadata") or {}).get("next_cursor") or "").strip()
                                            or None
                                        )
                                        page_idx += 1
                                        if not rep_cursor or not replies_resp.get("has_more"):
                                            break
                                        if rep_cursor in seen_rep_cursors:
                                            warnings.append(f"Repeated reply cursor for {ch_id}/{ts}; stopping thread loop.")
                                            ch_had_error = True
                                            failed_targets[ch_id] = f"Repeated reply cursor for thread {ts}"
                                            break
                                        seen_rep_cursors.add(rep_cursor)
                                except ConnectorAuthError:
                                    raise
                                except ConnectorError as exc:
                                    msg_warn = f"Failed fetching thread {ts}: {exc}"
                                    warnings.append(msg_warn)
                                    ch_had_error = True
                                    failed_targets[ch_id] = msg_warn

                            ch_records.append(
                                {
                                    "id": f"slack-{ch_id}-{ts}",
                                    "source": "slack",
                                    "channel": ch_label,
                                    "ts": ts,
                                    "thread_ts": msg.get("thread_ts") or ts,
                                    "user": author,
                                    "team": team_name,
                                    "permalink": permalink,
                                    "text": "\n".join(thread_texts),
                                    "reactions": msg.get("reactions"),
                                    "synthetic": False,
                                }
                            )
                            batch_max_ts = _max_slack_ts(batch_max_ts, ts)
                            batch_min_ts = _min_slack_ts(batch_min_ts, ts)

                            if len(records) + len(ch_records) >= limit:
                                has_more_in_page = any(
                                    isinstance(rem, dict)
                                    and rem.get("subtype") not in {"channel_join", "channel_leave"}
                                    and str(rem.get("ts") or "")
                                    and str(rem.get("text") or "").strip()
                                    for rem in messages[msg_idx + 1 :]
                                )
                                if has_more_in_page or (resp_has_more and bool(next_hist_cursor)):
                                    ch_truncated = True
                                break

                        if ch_truncated or len(records) + len(ch_records) >= limit:
                            break
                        if not next_hist_cursor or not resp_has_more:
                            break
                        if next_hist_cursor in seen_hist_cursors:
                            msg_loop = f"Slack pagination cursor repeated for {ch_id}; stopping loop."
                            warnings.append(msg_loop)
                            ch_had_error = True
                            failed_targets[ch_id] = msg_loop
                            break
                        seen_hist_cursors.add(next_hist_cursor)
                        hist_cursor = next_hist_cursor
                except ConnectorAuthError:
                    raise
                except ConnectorError as exc:
                    if len(target_channels) == 1:
                        raise
                    warnings.append(f"Slack sync failed for {ch_id}: {exc}")
                    ch_had_error = True
                    failed_targets[ch_id] = str(exc)

                records.extend(ch_records)
                if ch_had_error:
                    # Do not advance cursor or delete active backfill checkpoint on failed channel
                    continue

                if ch_truncated:
                    # Channel has older messages un-fetched past batch_min_ts; defer high-watermark commit
                    # and checkpoint reverse-chronological backfill at batch_min_ts.
                    truncated_targets.add(ch_id)
                    if batch_min_ts:
                        per_channel_cursors[before_key] = batch_min_ts
                    merged_pending = _max_slack_ts(pending_max, batch_max_ts)
                    if merged_pending:
                        per_channel_cursors[pending_max_key] = merged_pending
                else:
                    # Drained channel completely back down to ch_since; promote full watermark safely.
                    per_channel_cursors.pop(before_key, None)
                    per_channel_cursors.pop(pending_max_key, None)
                    completed_high = _max_slack_ts(ch_since, _max_slack_ts(pending_max, batch_max_ts))
                    if completed_high:
                        per_channel_cursors[ch_id] = completed_high
                        if not failed_targets and not truncated_targets:
                            max_ts = _max_slack_ts(max_ts, completed_high)

        if failed_targets and not records and len(failed_targets) >= len(target_channels):
            raise ConnectorError("; ".join(failed_targets.values()))

        summary_cursor = max_ts if (not failed_targets and not truncated_targets) else since
        return ConnectorFetchResult(
            records=records,
            summary_cursor=summary_cursor,
            target_cursors=per_channel_cursors,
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
