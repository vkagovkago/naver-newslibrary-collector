"""Checkpoint manager for crash-safe, resumable newspaper collection."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


@dataclass
class CheckpointState:
    """Persistent state of a collection job."""

    query: dict[str, Any] = field(default_factory=dict)
    total_count: int = 0
    last_completed_page: int = 0
    completed_dates: list[str] = field(default_factory=list)
    search_completed: bool = False
    discovered_ids: list[str] = field(default_factory=list)
    collected_ids: list[str] = field(default_factory=list)
    failed_ids: dict[str, str] = field(default_factory=dict)
    updated_at: str = ""

    def __post_init__(self) -> None:
        self._discovered_set: set[str] = set(self.discovered_ids)
        self._collected_set: set[str] = set(self.collected_ids)
        self._completed_dates_set: set[str] = set(self.completed_dates)

    def mark_date_completed(self, date_office_key: str) -> None:
        if date_office_key not in self._completed_dates_set:
            self._completed_dates_set.add(date_office_key)
            self.completed_dates.append(date_office_key)

    def is_date_completed(self, date_office_key: str) -> bool:
        return date_office_key in self._completed_dates_set

    def add_discovered(self, article_id: str) -> bool:
        if not article_id or article_id in self._discovered_set:
            return False
        self._discovered_set.add(article_id)
        self.discovered_ids.append(article_id)
        return True

    def mark_collected(self, article_id: str) -> None:
        if article_id not in self._collected_set:
            self._collected_set.add(article_id)
            self.collected_ids.append(article_id)
        self.failed_ids.pop(article_id, None)

    def mark_failed(self, article_id: str, reason: str) -> None:
        self.failed_ids[article_id] = reason

    def is_collected(self, article_id: str) -> bool:
        return article_id in self._collected_set

    def pending_ids(self, *, retry_failed: bool = True) -> list[str]:
        result = []
        for aid in self.discovered_ids:
            if aid in self._collected_set:
                continue
            if not retry_failed and aid in self.failed_ids:
                continue
            result.append(aid)
        return result


class CheckpointManager:
    """Atomic JSON checkpoint reader/writer."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def exists(self) -> bool:
        return self.path.exists()

    def load(self) -> CheckpointState:
        with self.path.open("r", encoding="utf-8") as f:
            raw = json.load(f)
        return CheckpointState(
            query=raw.get("query") or {},
            total_count=int(raw.get("total_count") or 0),
            last_completed_page=int(raw.get("last_completed_page") or 0),
            completed_dates=list(raw.get("completed_dates") or []),
            search_completed=bool(raw.get("search_completed", False)),
            discovered_ids=list(raw.get("discovered_ids") or []),
            collected_ids=list(raw.get("collected_ids") or []),
            failed_ids=dict(raw.get("failed_ids") or {}),
            updated_at=str(raw.get("updated_at") or ""),
        )

    def save(self, state: CheckpointState) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        state.updated_at = datetime.now(timezone.utc).isoformat()
        payload = {
            "query": state.query,
            "total_count": state.total_count,
            "last_completed_page": state.last_completed_page,
            "completed_dates": state.completed_dates,
            "search_completed": state.search_completed,
            "discovered_ids": state.discovered_ids,
            "collected_ids": state.collected_ids,
            "failed_ids": state.failed_ids,
            "updated_at": state.updated_at,
        }
        tmp_path = self.path.with_suffix(".tmp")
        serialized = json.dumps(payload, ensure_ascii=False, indent=2)
        serialized = serialized.encode("utf-8", errors="ignore").decode("utf-8")
        with tmp_path.open("w", encoding="utf-8") as f:
            f.write(serialized)
        tmp_path.replace(self.path)
