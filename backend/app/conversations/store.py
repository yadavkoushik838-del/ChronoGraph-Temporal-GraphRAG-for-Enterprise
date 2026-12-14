from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class ConversationStore:
    """File-backed persistent store for multi-turn forensic investigation chat sessions."""

    def __init__(self, storage_dir: str | Path):
        self.file_path = Path(storage_dir) / "conversations.json"
        self.sessions: dict[str, dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        if not self.file_path.exists():
            return
        try:
            self.sessions = json.loads(self.file_path.read_text(encoding="utf-8"))
        except Exception:
            self.sessions = {}

    def _save(self) -> None:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self.file_path.write_text(json.dumps(self.sessions, indent=2), encoding="utf-8")

    def list_sessions(self) -> list[dict[str, Any]]:
        items = [
            {
                "session_id": s["session_id"],
                "title": s["title"],
                "created_at": s["created_at"],
                "updated_at": s["updated_at"],
                "message_count": len(s.get("messages", [])),
            }
            for s in self.sessions.values()
        ]
        items.sort(key=lambda item: item["updated_at"], reverse=True)
        return items

    def create_session(self, title: str = "New Investigation") -> dict[str, Any]:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        sid = f"chat-{uuid.uuid4().hex[:10]}"
        session = {
            "session_id": sid,
            "title": title,
            "created_at": now,
            "updated_at": now,
            "messages": [],
        }
        self.sessions[sid] = session
        self._save()
        return session

    def get_session(self, session_id: str) -> dict[str, Any] | None:
        return self.sessions.get(session_id)

    def append_turn(
        self,
        session_id: str | None,
        question: str,
        response_payload: dict[str, Any],
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if not session_id or session_id not in self.sessions:
            title = question[:56] + ("..." if len(question) > 56 else "")
            session = self.create_session(title=title)
            session_id = session["session_id"]
        else:
            session = self.sessions[session_id]
            if not session.get("messages"):
                session["title"] = question[:56] + ("..." if len(question) > 56 else "")

        session["messages"].append(
            {
                "id": f"msg-{uuid.uuid4().hex[:8]}",
                "role": "user",
                "content": question,
                "timestamp": now,
            }
        )
        session["messages"].append(
            {
                "id": f"msg-{uuid.uuid4().hex[:8]}",
                "role": "assistant",
                "content": response_payload.get("answer", ""),
                "timestamp": now,
                "metadata": {
                    "citations": response_payload.get("citations", []),
                    "evidence": response_payload.get("evidence", []),
                    "subgraph": response_payload.get("subgraph", {}),
                    "follow_up_questions": response_payload.get("follow_up_questions", []),
                    "synthesis_mode": response_payload.get("synthesis_mode", ""),
                    "query_plan": response_payload.get("query_plan"),
                    "sections": response_payload.get("sections"),
                },
            }
        )
        session["updated_at"] = now
        self._save()
        return session

    def delete_session(self, session_id: str) -> bool:
        if session_id in self.sessions:
            del self.sessions[session_id]
            self._save()
            return True
        return False
