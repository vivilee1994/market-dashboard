"""幣安公開行情客戶端（免 API key）：REST klines / exchangeInfo + WebSocket kline_1m。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

ROOT = Path(__file__).resolve().parent.parent
SYMBOLS_PATH = ROOT / "data" / "binance_symbols.json"

REST_BASES = ["https://api.binance.com", "https://data-api.binance.vision"]
WS_BASE = "wss://stream.binance.com:9443/stream"

# 沒有 symbols 檔時的預設清單（覆蓋常見交易對）
DEFAULT_SYMBOLS: dict[str, dict[str, Any]] = {
    "BTCUSDT": {"baseAsset": "BTC", "quoteAsset": "USDT", "pricePrecision": 2, "minTick": 0.01},
    "ETHUSDT": {"baseAsset": "ETH", "quoteAsset": "USDT", "pricePrecision": 2, "minTick": 0.01},
    "BNBUSDT": {"baseAsset": "BNB", "quoteAsset": "USDT", "pricePrecision": 2, "minTick": 0.01},
    "SOLUSDT": {"baseAsset": "SOL", "quoteAsset": "USDT", "pricePrecision": 2, "minTick": 0.01},
    "XRPUSDT": {"baseAsset": "XRP", "quoteAsset": "USDT", "pricePrecision": 4, "minTick": 0.0001},
    "DOGEUSDT": {"baseAsset": "DOGE", "quoteAsset": "USDT", "pricePrecision": 5, "minTick": 0.00001},
}


def _fetch_json(path: str, params: Optional[dict[str, str]] = None, timeout: int = 30) -> Any:
    qs = f"?{urllib.parse.urlencode(params)}" if params else ""
    last: Optional[Exception] = None
    for base in REST_BASES:
        try:
            req = urllib.request.Request(base + path + qs, headers={"User-Agent": "market-dashboard/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.load(resp)
        except Exception as exc:  # noqa: BLE001 — 換 mirror 再試
            last = exc
    raise RuntimeError(f"Binance 請求失敗 {path}: {last}")


def _tick_decimals(tick_size: str) -> int:
    text = ("%f" % float(tick_size)).rstrip("0").rstrip(".")
    return 0 if "." not in text else len(text.split(".")[1])


def load_symbols() -> dict[str, dict[str, Any]]:
    if SYMBOLS_PATH.exists():
        try:
            data = json.loads(SYMBOLS_PATH.read_text(encoding="utf-8"))
            merged = dict(DEFAULT_SYMBOLS)
            merged.update(data)
            return merged
        except Exception:  # noqa: BLE001
            pass
    return dict(DEFAULT_SYMBOLS)


def refresh_symbols() -> int:
    """抓 exchangeInfo 並把 USDT 現貨交易對寫到 data/binance_symbols.json。"""
    info = _fetch_json("/api/v3/exchangeInfo", timeout=60)
    out: dict[str, dict[str, Any]] = {}
    for sym in info.get("symbols", []):
        if sym.get("status") != "TRADING" or sym.get("quoteAsset") != "USDT":
            continue
        if not any(f.get("filterType") == "PRICE_FILTER" for f in sym.get("filters", [])):
            continue
        tick = "0.01"
        for f in sym.get("filters", []):
            if f.get("filterType") == "PRICE_FILTER":
                tick = str(f.get("tickSize") or tick)
                break
        out[sym["symbol"]] = {
            "baseAsset": sym.get("baseAsset", ""),
            "quoteAsset": "USDT",
            "pricePrecision": _tick_decimals(tick),
            "minTick": float(tick),
        }
    SYMBOLS_PATH.parent.mkdir(parents=True, exist_ok=True)
    SYMBOLS_PATH.write_text(json.dumps(out, ensure_ascii=False), encoding="utf-8")
    return len(out)


def fetch_klines(
    symbol: str,
    interval: str,
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
    limit: int = 1000,
) -> list[dict[str, Any]]:
    params = {"symbol": symbol.upper(), "interval": interval, "limit": str(limit)}
    if start_ms is not None:
        params["startTime"] = str(int(start_ms))
    if end_ms is not None:
        params["endTime"] = str(int(end_ms))
    raw = _fetch_json("/api/v3/klines", params)
    return [
        {
            "time": int(k[0]),
            "open": float(k[1]),
            "high": float(k[2]),
            "low": float(k[3]),
            "close": float(k[4]),
            "volume": float(k[5]),
        }
        for k in raw
    ]


def ensure_history(store: Any, symbol: str, days: int = 30) -> dict[str, int]:
    """補齊幣安 1m（近 days 天，增量）與 1d（1000 根）歷史到 SQLite。"""
    symbol = symbol.upper()
    now_ms = int(time.time() * 1000)
    written_1m = 0
    meta_key = f"binance_1m:{symbol}"
    last_raw = store.meta_get(meta_key)
    if not last_raw or now_ms - int(last_raw) >= 12 * 3600 * 1000:
        cursor = int(last_raw) - 2 * 60_000 if last_raw else now_ms - days * 86_400_000
        for _ in range(80):
            if cursor >= now_ms:
                break
            bars = fetch_klines(symbol, "1m", start_ms=cursor, limit=1000)
            if not bars:
                break
            store.upsert_1m(
                symbol,
                [(b["time"], b["open"], b["high"], b["low"], b["close"], int(b["volume"])) for b in bars],
            )
            written_1m += len(bars)
            cursor = bars[-1]["time"] + 60_000
            if len(bars) < 1000:
                break
        store.meta_set(meta_key, str(min(cursor, now_ms)))

    written_1d = 0
    meta_d = f"binance_1d:{symbol}"
    last_d = store.meta_get(meta_d)
    if not last_d or now_ms - int(last_d) >= 12 * 3600 * 1000:
        bars = fetch_klines(symbol, "1d", limit=1000)
        rows = []
        for b in bars:
            day = datetime.fromtimestamp(b["time"] / 1000, tz=timezone.utc).date().isoformat()
            rows.append(
                {
                    "date": day,
                    "open": b["open"],
                    "high": b["high"],
                    "low": b["low"],
                    "close": b["close"],
                    "volume": int(b["volume"]),
                    "source": "BINANCE",
                }
            )
        store.upsert_1d(symbol, rows)
        store.meta_set(meta_d, str(now_ms))
        written_1d = len(rows)
    return {"1m": written_1m, "1d": written_1d}


class BinanceStream:
    """訂閱幣安 kline_1m 串流；商品清單變動時自動重連。"""

    def __init__(self, on_bar: Callable[[str, dict[str, Any], bool], None]) -> None:
        self.on_bar = on_bar
        self._desired: set[str] = set()
        self._wake = asyncio.Event()
        self._ws: Any = None

    async def add(self, symbol: str) -> None:
        symbol = symbol.upper()
        if symbol in self._desired:
            return
        self._desired.add(symbol)
        self._wake.set()
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()

    async def remove(self, symbol: str) -> None:
        symbol = symbol.upper()
        if symbol not in self._desired:
            return
        self._desired.discard(symbol)
        self._wake.set()
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()

    async def run(self) -> None:
        import websockets

        backoff = 2.0
        while True:
            if not self._desired:
                self._wake.clear()
                if not self._desired:
                    await self._wake.wait()
                continue
            self._wake.clear()
            streams = "/".join(f"{s.lower()}@kline_1m" for s in sorted(self._desired))
            url = f"{WS_BASE}?streams={streams}"
            try:
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20, close_timeout=5, max_size=2**22
                ) as ws:
                    self._ws = ws
                    backoff = 2.0
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except Exception:  # noqa: BLE001
                            continue
                        data = msg.get("data") or msg
                        if data.get("e") != "kline":
                            continue
                        k = data.get("k") or {}
                        symbol = str(data.get("s") or "").upper()
                        if symbol not in self._desired:
                            continue
                        bar = {
                            "time": int(k["t"]),
                            "open": float(k["o"]),
                            "high": float(k["h"]),
                            "low": float(k["l"]),
                            "close": float(k["c"]),
                            "volume": float(k["v"]),
                        }
                        try:
                            self.on_bar(symbol, bar, bool(k.get("x")))
                        except Exception as exc:  # noqa: BLE001
                            print(f"[binance] on_bar 錯誤: {exc}", flush=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                print(f"[binance] stream 錯誤: {exc}", flush=True)
            finally:
                self._ws = None
            if not self._desired:
                continue
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60.0)


if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "refresh":
        print(f"[binance] 已更新 {refresh_symbols()} 個 USDT 交易對 → {SYMBOLS_PATH}")

