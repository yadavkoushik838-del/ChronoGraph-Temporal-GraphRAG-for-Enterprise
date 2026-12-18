from __future__ import annotations

import copy
import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.observability import write_json_atomic


class ConversationStore:
    """Thread-safe file-backed persistent store for multi-turn forensic investigation chat sessions."""

    def __init__(self, storage_dir: str | Path):
        self.file_path = Path(storage_dir) / "conversations.json"
        self._lock = threading.RLock()
        self.sessions: dict[str, dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        with self._lock:
            if not self.file_path.exists():
                return
            try:
                loaded = json.loads(self.file_path.read_text(encoding="utf-8"))
                self.sessions = loaded if isinstance(loaded, dict) else {}
            except Exception:
                self.sessions = {}

    def _save(self) -> None:
        with self._lock:
            write_json_atomic(self.file_path, self.sessions, indent=2)

    def list_sessions(self) -> list[dict[str, Any]]:
        with self._lock:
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
        with self._lock:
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
            return copy.deepcopy(session)

    def get_session(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            session = self.sessions.get(session_id)
            return copy.deepcopy(session) if session is not None else None

    def append_turn(
        self,
        session_id: str | None,
        question: str,
        response_payload: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if not session_id or session_id not in self.sessions:
                title = question[:56] + ("..." if len(question) > 56 else "")
                session = self.create_session(title=title)
                session_id = session["session_id"]
                session = self.sessions[session_id]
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
            return copy.deepcopy(session)

    def delete_session(self, session_id: str) -> bool:
        with self._lock:
            if session_id in self.sessions:
                del self.sessions[session_id]
                self._save()
                return True
            return False
