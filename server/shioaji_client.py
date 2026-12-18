"""永豐 Shioaji 客戶端：本專案唯一允許 import shioaji 的檔案。"""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional

from dotenv import load_dotenv
from shioaji import QuoteType, QuoteVersion, Shioaji, TickFOPv1, TickSTKv1

_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"

_api: Optional[Shioaji] = None
_txfr1_contract = None
_tick_count = 0

# 以下為多商品版新增的全域狀態
_rpc_lock = threading.RLock()
_contract_cache: dict[str, Any] = {}
_subscribed: set[str] = set()
_target_aliases: dict[str, str] = {}
_tick_sink: Optional[Callable[[dict[str, Any]], None]] = None

CONTRACTS_DIR = Path.home() / ".shioaji" / "contracts-v2-1.8"
# kbars 的 ts 是台北時間的 bar 收盤時刻（naive epoch ns），換成 UTC epoch 要扣 8 小時與 1 分鐘
KBAR_TZ_OFFSET_MS = 8 * 3600 * 1000
KBAR_BAR_MS = 60_000


def login() -> Shioaji:
    """登入永豐 Shioaji，成功回傳 api 並存到 _api。重新登入時會清掉舊連線與快取。"""
    global _api

    load_dotenv(_ENV_PATH)
    api_key = os.environ.get("SHIOAJI_API_KEY")
    secret_key = os.environ.get("SHIOAJI_SECRET_KEY")
    if not api_key or not secret_key:
        raise RuntimeError(
            f"缺少 SHIOAJI_API_KEY / SHIOAJI_SECRET_KEY，請在 {_ENV_PATH} 填入"
        )

    api = Shioaji()
    try:
        accounts = api.login(api_key, secret_key)
    except Exception as exc:
        print(f"[ERROR] 永豐登入失敗：{exc}")
        raise

    print(f"[OK] 永豐登入成功，取得 {len(accounts)} 個帳號")
    old = _api
    if old is not None:
        try:
            old.logout()
        except Exception:  # noqa: BLE001 — 舊連線可能早已失效
            pass
    _contract_cache.clear()
    _subscribed.clear()
    _target_aliases.clear()
    _api = api
    return api


def subscribe_txfr1(on_tick: Callable[[TickFOPv1], None]) -> None:
    """訂閱台指期連續合約 TXFR1 的 Tick，每筆 Tick 交給 on_tick。"""
    global _txfr1_contract

    if _api is None:
        raise RuntimeError("尚未登入，請先呼叫 login()")

    contract = _api.contracts.get("TXFR1")
    if contract is None:
        raise RuntimeError("找不到合約 TXFR1")
    _txfr1_contract = contract
    info = _api.contracts.info(contract)
    print(f"[OK] 合約 {contract.code} {info.name} ({contract.exchange})")

    _api.set_on_tick_fop_v1_callback(on_tick)
    _api.subscribe(contract, quote_type=QuoteType.Tick, version=QuoteVersion.v1)
    print("[OK] 已訂閱 TXFR1 Tick，等待報價…")


def _on_tick(tick: TickFOPv1) -> None:
    """示範回呼：每筆 Tick 印一行。"""
    global _tick_count
    _tick_count += 1
    print(
        f"#{_tick_count} TXFR1 | {tick.datetime} | 成交價 {tick.close} | "
        f"單筆量 {tick.volume} | 累計量 {tick.total_volume} | 模擬 {tick.simtrade}",
        flush=True,
    )


def main() -> None:
    api = login()
    subscribe_txfr1(_on_tick)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[OK] 收到 Ctrl+C，退訂並登出")
        if _txfr1_contract is not None:
            api.unsubscribe(
                _txfr1_contract, quote_type=QuoteType.Tick, version=QuoteVersion.v1
            )
        api.logout()


if __name__ == "__main__":
    main()


# ---------------------------------------------------------------------------
# 多商品版：合約 / 訂閱 / 歷史 K / 流量
# ---------------------------------------------------------------------------


def is_ready() -> bool:
    """是否已登入 Shioaji。"""
    return _api is not None


def get_contract(code: str) -> Any:
    """取得合約物件（含快取）；找不到時拋錯。"""
    if _api is None:
        raise RuntimeError("尚未登入，請先呼叫 login()")
    contract = _contract_cache.get(code)
    if contract is None:
        try:
            contract = _api.contracts.get(code)
        except Exception:  # noqa: BLE001 — shioaji 對不存在的代碼會拋例外
            contract = None
        if contract is None:
            raise RuntimeError(f"找不到合約 {code}")
        _contract_cache[code] = contract
    return contract


def load_contracts() -> dict[str, list[dict[str, Any]]]:
    """讀取本機永豐合約快取 parquet（不呼叫 API、不花流量）。

    回傳 {"fut": [...], "stk": [...]}，每列為 dict，含 exchange / target_code 等欄位。
    """
    import pandas as pd

    def _read(name: str) -> list[dict[str, Any]]:
        path = CONTRACTS_DIR / name
        if not path.exists():
            return []
        df = pd.read_parquet(path)
        return df.astype(object).where(pd.notna(df), None).to_dict("records")

    fut_base = {r["code"]: r for r in _read("TW-FUT-base.parquet")}
    fut: list[dict[str, Any]] = []
    for row in _read("TW-FUT-info.parquet"):
        base = fut_base.get(row["code"], {})
        row["exchange"] = base.get("exchange") or "TAIFEX"
        row["target_code"] = base.get("target_code") or ""
        fut.append(row)

    stk_base = {r["code"]: r for r in _read("TW-STK-base.parquet")}
    stk: list[dict[str, Any]] = []
    for row in _read("TW-STK-info.parquet"):
        base = stk_base.get(row["code"], {})
        row["exchange"] = base.get("exchange") or "TSE"
        stk.append(row)
    return {"fut": fut, "stk": stk}


def set_tick_sink(sink: Callable[[dict[str, Any]], None]) -> None:
    """設定統一的 Tick 接收器；若已登入會同時掛上 FOP / STK 的 v1 回呼。"""
    global _tick_sink
    _tick_sink = sink
    if _api is not None:
        _api.set_on_tick_fop_v1_callback(_on_fop_tick)
        _api.set_on_tick_stk_v1_callback(_on_stk_tick)


def _normalize_tick(tick: Any) -> Optional[dict[str, Any]]:
    """TickFOPv1 / TickSTKv1 → 統一格式（ts 為 UTC epoch 毫秒）。"""
    try:
        price = float(tick.close)
    except (TypeError, ValueError):
        return None
    dt = tick.datetime
    if dt.tzinfo is None:
        from datetime import timezone, timedelta

        dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
    ts_ms = int(dt.timestamp() * 1000)
    return {
        "ts": ts_ms,
        "time": dt.isoformat(sep=" "),
        "price": price,
        "volume": int(getattr(tick, "volume", 0) or 0),
        "totalVolume": int(getattr(tick, "total_volume", 0) or 0),
        "simtrade": bool(getattr(tick, "simtrade", False)),
    }


def _dispatch_tick(tick: Any) -> None:
    if _tick_sink is None:
        return
    code = getattr(tick, "code", "")
    if code in _subscribed:
        symbol = code
    else:
        symbol = _target_aliases.get(code)
        if symbol is None:
            return
    message = _normalize_tick(tick)
    if message is None:
        return
    message["symbol"] = symbol
    message["code"] = code
    message["type"] = "tick"
    _tick_sink(message)


def _on_fop_tick(tick: TickFOPv1) -> None:
    _dispatch_tick(tick)


def _on_stk_tick(tick: TickSTKv1) -> None:
    _dispatch_tick(tick)


def subscribe(code: str) -> None:
    """訂閱單一合約的 Tick（QuoteType.Tick / v1），不消耗流量額度。"""
    if _api is None:
        raise RuntimeError("尚未登入，請先呼叫 login()")
    with _rpc_lock:
        contract = get_contract(code)
        _api.subscribe(contract, quote_type=QuoteType.Tick, version=QuoteVersion.v1)
        _subscribed.add(contract.code)
        _subscribed.add(code)
        target_code = getattr(contract, "target_code", None)
        if target_code:
            _target_aliases[target_code] = code


def unsubscribe(code: str) -> None:
    """取消訂閱單一合約的 Tick。"""
    if _api is None:
        return
    with _rpc_lock:
        contract = _contract_cache.get(code) or get_contract(code)
        _api.unsubscribe(contract, quote_type=QuoteType.Tick, version=QuoteVersion.v1)
        _subscribed.discard(contract.code)
        _subscribed.discard(code)
        target_code = getattr(contract, "target_code", None)
        if target_code and _target_aliases.get(target_code) == code:
            _target_aliases.pop(target_code, None)


def subscribed_codes() -> list[str]:
    return sorted(_subscribed)


def kbars(
    code: str, start: str, end: str, timeout: int = 30000
) -> list[dict[str, Any]]:
    """抓 1 分鐘 K（永豐 kbars），回傳 [{time(UTC epoch ms, bar 開始), open, high, low, close, volume}]。"""
    if _api is None:
        raise RuntimeError("尚未登入，請先呼叫 login()")
    with _rpc_lock:
        contract = get_contract(code)
        kb = _api.kbars(contract, start=start, end=end, timeout=timeout)
    rows: list[dict[str, Any]] = []
    for i in range(len(kb.ts)):
        # ts 是台北時間的 bar 收盤時刻（naive epoch ns）
        start_ms = int(kb.ts[i]) // 1_000_000 - KBAR_TZ_OFFSET_MS - KBAR_BAR_MS
        rows.append(
            {
                "time": start_ms,
                "open": float(kb.Open[i]),
                "high": float(kb.High[i]),
                "low": float(kb.Low[i]),
                "close": float(kb.Close[i]),
                "volume": int(kb.Volume[i]),
            }
        )
    return rows


def usage(timeout: int = 30000) -> dict[str, Any]:
    """當日流量與連線用量（可設逾時，供連線心跳使用）。"""
    if _api is None:
        raise RuntimeError("尚未登入，請先呼叫 login()")
    with _rpc_lock:
        out = _api.usage(timeout=timeout)
    return {
        "connections": int(out.connections),
        "bytes": int(out.bytes),
        "limit_bytes": int(out.limit_bytes),
        "remaining_bytes": int(out.remaining_bytes),
    }
