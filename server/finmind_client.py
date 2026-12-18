"""FinMind API v4 客戶端（免費、免 token 即可用；有 FINMIND_TOKEN 時自動帶入）。"""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from typing import Any, Optional

BASE_URL = "https://api.finmindtrade.com/api/v4/data"


def fetch(
    dataset: str,
    data_id: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    timeout: int = 90,
) -> list[dict[str, Any]]:
    params: dict[str, str] = {"dataset": dataset}
    if data_id:
        params["data_id"] = data_id
    if start_date:
        params["start_date"] = start_date
    if end_date:
        params["end_date"] = end_date
    token = os.environ.get("FINMIND_TOKEN")
    if token:
        params["token"] = token
    url = f"{BASE_URL}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers={"User-Agent": "market-dashboard/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.load(resp)
    status = payload.get("status")
    if status != 200:
        raise RuntimeError(f"FinMind 錯誤 {status}: {payload.get('msg')} ({dataset} {data_id})")
    return payload.get("data") or []
