from __future__ import annotations

from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorAuthError, ConnectorError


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

    def fetch_records(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, list[str]]:
        if not self.is_configured():
            raise ConnectorAuthError("SLACK_BOT_TOKEN is not configured.")

        warnings: list[str] = []
        records: list[dict[str, Any]] = []
        max_ts = since
        per_channel_cursors: dict[str, str] = dict(target_cursors or {})
        user_cache: dict[str, str] = {}

        with self._build_client(headers=self._headers()) as client:
            auth = self._slack_get(client, "auth.test")
            team_name = self.workspace_name or str(auth.get("team") or "Slack Workspace")
            team_url = str(auth.get("url") or "").rstrip("/")

            target_channels = [t.strip() for t in (targets or self.channel_ids) if t.strip()]
            channel_names: dict[str, str] = {}

            if not target_channels:
                cursor: str | None = None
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
                    cursor = (listing.get("response_metadata") or {}).get("next_cursor") or None
                    if not cursor:
                        break

            if not target_channels:
                warnings.append("No Slack channels found or configured in SLACK_CHANNEL_IDS.")
                self.last_target_cursors = per_channel_cursors
                return [], since, warnings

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
                except ConnectorError:
                    user_cache[uid] = uid
                return user_cache[uid]

            for ch_id in target_channels:
                if len(records) >= limit:
                    break
                ch_label = channel_names.get(ch_id, ch_id)
                ch_since = since if since is not None else per_channel_cursors.get(ch_id)
                ch_max_ts = ch_since
                hist_cursor: str | None = None

                while len(records) < limit:
                    params = {"channel": ch_id, "limit": min(100, limit - len(records))}
                    if ch_since:
                        params["oldest"] = ch_since
                    if hist_cursor:
                        params["cursor"] = hist_cursor

                    history = self._slack_get(client, "conversations.history", params=params)
                    messages = history.get("messages", [])

                    for msg in messages:
                        if msg.get("subtype") in {"channel_join", "channel_leave"}:
                            continue
                        ts = str(msg.get("ts") or "")
                        text = str(msg.get("text") or "").strip()
                        if not ts or not text:
                            continue

                        author = resolve_user(msg.get("user")) or msg.get("username")
                        permalink = (
                            f"{team_url}/archives/{ch_id}/p{ts.replace('.', '')}"
                            if team_url
                            else f"{ch_id}/{ts}"
                        )

                        # Fetch all pages of thread replies when present
                        thread_texts = [text]
                        if int(msg.get("reply_count") or 0) > 0:
                            try:
                                rep_cursor: str | None = None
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
                                    rep_cursor = (replies_resp.get("response_metadata") or {}).get("next_cursor") or None
                                    page_idx += 1
                                    if not rep_cursor or not replies_resp.get("has_more"):
                                        break
                            except ConnectorError as exc:
                                warnings.append(f"Failed fetching thread {ts}: {exc}")

                        records.append(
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
                        if not ch_max_ts or float(ts) > float(ch_max_ts):
                            ch_max_ts = ts
                        if not max_ts or float(ts) > float(max_ts):
                            max_ts = ts
                        if len(records) >= limit:
                            break

                    hist_cursor = (history.get("response_metadata") or {}).get("next_cursor") or None
                    if not hist_cursor or not history.get("has_more"):
                        break

                if ch_max_ts:
                    per_channel_cursors[ch_id] = ch_max_ts

        self.last_target_cursors = per_channel_cursors
        return records, max_ts, warnings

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
