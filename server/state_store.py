"""共用狀態文件：畫圖、Chart 設定、外觀的跨裝置同步（JSON 檔、原子寫入）。"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Optional


class StateStore:
    """以單一 JSON 檔保存 {key: {value, rev, updatedAt, by}} 文件。"""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._lock = threading.Lock()
        self._docs: dict[str, dict[str, Any]] = {}
        self._load()

    # --- 內部 ---------------------------------------------------------------
    def _load(self) -> None:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001 — 檔案不存在或壞掉就從空白開始
            return
        docs = raw.get("docs") if isinstance(raw, dict) and isinstance(raw.get("docs"), dict) else raw
        if not isinstance(docs, dict):
            return
        for key, doc in docs.items():
            if not isinstance(doc, dict) or "value" not in doc:
                continue
            self._docs[str(key)] = {
                "value": doc.get("value"),
                "rev": int(doc.get("rev") or 1),
                "updatedAt": int(doc.get("updatedAt") or 0),
                "by": str(doc.get("by") or ""),
            }

    def _flush_locked(self) -> None:
        payload = json.dumps({"docs": self._docs}, ensure_ascii=False)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, self.path)

    # --- 對外 ---------------------------------------------------------------
    def snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {key: dict(doc) for key, doc in self._docs.items()}

    def get(self, key: str) -> Optional[dict[str, Any]]:
        with self._lock:
            doc = self._docs.get(key)
            return dict(doc) if doc is not None else None

    def put(self, key: str, value: Any, by: str = "") -> tuple[dict[str, Any], bool]:
        """寫入文件；值完全相同就不升 rev（changed=False，不推播）。"""
        with self._lock:
            cur = self._docs.get(key)
            if cur is not None and cur["value"] == value:
                return dict(cur), False
            doc = {
                "value": value,
                "rev": (cur["rev"] + 1) if cur is not None else 1,
                "updatedAt": int(time.time() * 1000),
                "by": by,
            }
            self._docs[key] = doc
            self._flush_locked()
            return dict(doc), True

    def delete(self, key: str) -> Optional[dict[str, Any]]:
        with self._lock:
            cur = self._docs.pop(key, None)
            if cur is None:
                return None
            self._flush_locked()
            return dict(cur)
