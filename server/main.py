"""FastAPI 後端：靜態前端 + 多商品 WebSocket + K 線歷史 API。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles

from server import bars as bars_mod
from server import binance_client
from server.bars import BarBuilder, BarStore, merge_minutes, parse_timeframe
from server.history import DEFAULT_DAILY_SYMBOLS, HistoryFiller
from server.instruments import Instruments
from server.shioaji_client import (
    is_ready as shioaji_ready,
    login,
    set_tick_sink,
    subscribe as shioaji_subscribe,
    unsubscribe as shioaji_unsubscribe,
    usage as shioaji_usage,
)
from server.state_store import StateStore

ROOT = Path(__file__).resolve().parent.parent
FRONTEND_DIST = ROOT / "frontend" / "dist"
DB_PATH = ROOT / "data" / "bars.db"
RECENT_TICKS_MAX = 600
UNSUBSCRIBE_GRACE_SECONDS = 45
SHIOAJI_HEARTBEAT_SECONDS = 60
STATE_PATH = ROOT / "data" / "app_state.json"
STATE_KEY_MAX_LEN = 200
STATE_VALUE_MAX_BYTES = 2 * 1024 * 1024
# /ws/state 的連線佇列（畫圖 / 設定 / 外觀的即時同步）
SYNC_SUBS: set["asyncio.Queue[dict[str, Any]]"] = set()


@dataclass(eq=False)  # eq=False → 以物件身分計算 hash，可放入 set
class Subscriber:
    queue: "asyncio.Queue[dict[str, Any]]"
    symbol: str
    timeframe: str


class MarketHub:
    """多商品中樞：WS 訂閱者管理、Tick→1m K、多週期推播、上游訂閱 ref-count。"""

    def __init__(self, store: BarStore, instr: Instruments) -> None:
        self.store = store
        self.instr = instr
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.status = "starting"
        self.status_message = ""
        self.last_tick: dict[str, dict[str, Any]] = {}
        self.filler: Optional[HistoryFiller] = None
        self.binance: Optional[binance_client.BinanceStream] = None
        self.builder = BarBuilder(store)
        self._subs: set[Subscriber] = set()
        self._recent: dict[str, deque[dict[str, Any]]] = {}
        self._tf_state: dict[tuple[str, str], dict[str, Any]] = {}
        self._tf_live_daily: dict[tuple[str, str], dict[str, Any]] = {}
        self._idle_tasks: dict[str, asyncio.Task[Any]] = {}
        self._upstream_active: set[str] = set()
        self._pending_upstream: set[str] = set()

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop

    # --- 狀態 / 送訊息 -------------------------------------------------------

    def call_on_loop(self, fn: Any, *args: Any) -> None:
        """可在任何執行緒呼叫。"""
        if self.loop is None or self.loop.is_closed():
            return
        self.loop.call_soon_threadsafe(fn, *args)

    @staticmethod
    def _put(sub: Subscriber, message: dict[str, Any]) -> None:
        queue = sub.queue
        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()  # 丟掉最舊的，保持最新
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(message)

    def set_status(self, status: str, message: str = "") -> None:
        self.status = status
        self.status_message = message
        payload = {"type": "status", "status": status, "message": message}
        for sub in list(self._subs):
            self._put(sub, payload)

    def hello_message(self) -> dict[str, Any]:
        return {
            "type": "status",
            "status": self.status,
            "message": self.status_message,
            "shioaji": shioaji_ready(),
        }

    # --- Tick / K 線 ---------------------------------------------------------

    def on_tick_threadsafe(self, tick: dict[str, Any]) -> None:
        """永豐回呼執行緒 → event loop。"""
        self.call_on_loop(self._on_tick, tick)

    def _on_tick(self, tick: dict[str, Any]) -> None:
        symbol = tick["symbol"]
        self.last_tick[symbol] = tick
        recent = self._recent.get(symbol)
        if recent is None:
            recent = deque(maxlen=RECENT_TICKS_MAX)
            self._recent[symbol] = recent
        recent.append(tick)
        for sub in list(self._subs):
            if sub.symbol == symbol:
                self._put(sub, tick)
        bar, _closed = self.builder.on_tick(symbol, tick["ts"], tick["price"], tick.get("volume", 0))
        if bar is not None:
            self._publish_bar_1m(symbol, bar)

    def on_binance_bar(self, symbol: str, bar: dict[str, Any], closed: bool) -> None:
        self.call_on_loop(self._on_binance_bar, symbol, bar, closed)

    def _on_binance_bar(self, symbol: str, bar: dict[str, Any], closed: bool) -> None:
        self.builder.on_bar_1m(symbol, bar, closed)
        self._publish_bar_1m(symbol, bar)

    def _publish_bar_1m(self, symbol: str, bar: dict[str, Any]) -> None:
        """把最新的 1m K 併入各訂閱者的週期，推播 {type:'bar'}。"""
        for sub in list(self._subs):
            if sub.symbol != symbol:
                continue
            try:
                n, unit = parse_timeframe(sub.timeframe)
            except ValueError:
                continue
            if unit == "d" and n == 1:
                self._publish_live_daily(sub, symbol, bar)
                continue
            if unit not in ("m", "h"):
                continue  # 週/月線、非期貨日線由 FinMind 日線補、盤後更新
            tf_ms = n * (60_000 if unit == "m" else 3_600_000)
            key = (symbol, sub.timeframe)
            bucket = bar["time"] - bar["time"] % tf_ms
            state = self._tf_state.get(key)
            if state is None or bucket > state["time"]:
                if state is not None:
                    prev = merge_minutes(state["minutes"], state["time"])
                    if prev is not None:
                        self._put(
                            sub,
                            {"type": "bar", "symbol": symbol, "timeframe": sub.timeframe, "bar": prev, "closed": True},
                        )
                state = {"time": bucket, "minutes": {}}
                self._tf_state[key] = state
            state["minutes"][bar["time"]] = dict(bar)
            merged = merge_minutes(state["minutes"], bucket)
            if merged is not None:
                self._put(
                    sub,
                    {"type": "bar", "symbol": symbol, "timeframe": sub.timeframe, "bar": merged, "closed": False},
                )

    def _publish_live_daily(self, sub: Subscriber, symbol: str, bar: dict[str, Any]) -> None:
        """期貨 1d：把 1m（夜盤 15:00~05:00＋日盤 08:45~13:45）併入成形中的全時段日 K 推播。

        跟 /bars 的即時聚合（bars.py::_overlay_live_daily）同一套規則；夜盤時段就開始長下一個交易日的日 K。
        """
        if not bars_mod.is_futures_continuous(symbol):
            return  # 股票日線只有日盤，盤後由 FinMind 補
        bucket = bars_mod.trading_day_start_ms(bar["time"])
        key = (symbol, sub.timeframe)
        state = self._tf_live_daily.get(key)
        if state is None or bucket > state["time"]:
            # 換交易日：先從 DB 補進這個交易日已收到的 1m（含前一晚 15:00 起的夜盤；16 天窗口蓋過週末/長假）
            minutes: dict[int, dict[str, Any]] = {}
            for ts, o, h, l, c, v in self.store.get_1m(
                symbol, end_ms=bar["time"], start_ms=bucket - 16 * 86_400_000
            ):
                if bars_mod.trading_day_start_ms(ts) == bucket:
                    minutes[ts] = {"time": ts, "open": o, "high": h, "low": l, "close": c, "volume": v}
            state = {"time": bucket, "minutes": minutes}
            self._tf_live_daily[key] = state
        state["minutes"][bar["time"]] = dict(bar)
        merged = merge_minutes(state["minutes"], bucket)
        if merged is not None:
            self._put(
                sub,
                {"type": "bar", "symbol": symbol, "timeframe": sub.timeframe, "bar": merged, "closed": False},
            )

    # --- 訂閱者 / 上游 ref-count --------------------------------------------

    def add_subscriber(self, symbol: str, timeframe: str) -> Subscriber:
        sub = Subscriber(queue=asyncio.Queue(maxsize=2000), symbol=symbol, timeframe=timeframe)
        self._subs.add(sub)
        idle = self._idle_tasks.pop(symbol, None)
        if idle is not None:
            idle.cancel()
        if symbol not in self._upstream_active and symbol not in self._pending_upstream:
            self._ensure_upstream(symbol)
        self.request_history(symbol, timeframe)
        return sub

    def remove_subscriber(self, sub: Subscriber) -> None:
        self._subs.discard(sub)
        if any(s.symbol == sub.symbol for s in self._subs):
            return
        old = self._idle_tasks.pop(sub.symbol, None)
        if old is not None:
            old.cancel()
        if self.loop is not None and not self.loop.is_closed():
            self._idle_tasks[sub.symbol] = self.loop.create_task(self._idle_unsubscribe(sub.symbol))

    async def _idle_unsubscribe(self, symbol: str) -> None:
        try:
            await asyncio.sleep(UNSUBSCRIBE_GRACE_SECONDS)
        except asyncio.CancelledError:
            return
        if any(s.symbol == symbol for s in self._subs):
            return
        self._idle_tasks.pop(symbol, None)
        if symbol in self.record_symbols():
            return  # 持續錄影的商品：圖表關掉也不退訂，1m K 才不會斷層
        await self._stop_upstream(symbol)

    def record_symbols(self) -> list[str]:
        """不管有沒有開圖都持續收 tick 的永豐期貨連續合約（台指期大／小／微台等）。

        1m K 只用 tick 組；若最後一個圖表關掉 45 秒就退訂，那段時間的分鐘會整段從缺（圖上變斷層）。
        這裡把追蹤清單（watchlist）裡的永豐商品＋預設日線期貨取期貨連續合約當長期訂閱對象。
        """
        out: set[str] = set(DEFAULT_DAILY_SYMBOLS)
        out.update(s for s, src in self.store.watchlist() if src == "shioaji")
        return sorted(
            s for s in out if self.instr.source(s) == "shioaji" and bars_mod.is_futures_continuous(s)
        )

    def start_recording(self) -> None:
        """啟動時就訂閱要持續錄 1m 的期貨（不依賴有沒有開圖；永豐尚未登入時排入 pending）。"""
        for symbol in self.record_symbols():
            if symbol not in self._upstream_active and symbol not in self._pending_upstream:
                self._ensure_upstream(symbol)

    def request_history(self, symbol: str, timeframe: str, days: Optional[int] = None) -> None:
        if self.filler is not None:
            self.filler.request(symbol, timeframe, days)

    def _spawn(self, coro: Any) -> None:
        if self.loop is not None and not self.loop.is_closed():
            self.loop.create_task(coro)

    def _ensure_upstream(self, symbol: str) -> None:
        src = self.instr.source(symbol)
        if src == "binance":
            if self.binance is not None:
                self._upstream_active.add(symbol)
                self._spawn(self.binance.add(symbol))
            return
        if src != "shioaji":
            return
        if not shioaji_ready():
            self._pending_upstream.add(symbol)
            return
        self._upstream_active.add(symbol)
        self._spawn(self._shioaji_subscribe(symbol))

    async def _shioaji_subscribe(self, symbol: str) -> None:
        try:
            await asyncio.to_thread(shioaji_subscribe, symbol)
            print(f"[sub] 永豐訂閱 {symbol}", flush=True)
        except Exception as exc:  # noqa: BLE001
            self._upstream_active.discard(symbol)
            print(f"[ERROR] 永豐訂閱 {symbol} 失敗：{exc}", flush=True)
            self.set_status("error", f"訂閱 {symbol} 失敗：{exc}")

    def on_shioaji_ready(self) -> None:
        self.set_status("connected", "永豐已登入")
        # 重新登入後舊的訂閱全部失效：pending 與先前已訂閱的永豐商品都要重訂
        targets = [
            s
            for s in set(self._pending_upstream) | set(self._upstream_active)
            if self.instr.source(s) == "shioaji"
        ]
        self._pending_upstream.difference_update(targets)
        for symbol in targets:
            self._upstream_active.discard(symbol)
            self._ensure_upstream(symbol)

    async def _stop_upstream(self, symbol: str) -> None:
        self._upstream_active.discard(symbol)
        self._pending_upstream.discard(symbol)
        if self.instr.source(symbol) == "binance":
            if self.binance is not None:
                with contextlib.suppress(Exception):
                    await self.binance.remove(symbol)
            return
        if shioaji_ready():
            with contextlib.suppress(Exception):
                await asyncio.to_thread(shioaji_unsubscribe, symbol)

    async def shutdown(self) -> None:
        for task in list(self._idle_tasks.values()):
            task.cancel()
        self._idle_tasks.clear()
        for symbol in list(self._upstream_active):
            await self._stop_upstream(symbol)


def _shioaji_try_connect(hub: MarketHub) -> bool:
    """嘗試登入永豐並掛上 Tick 回呼；失敗時把原因送到前端。"""
    try:
        login()
        set_tick_sink(hub.on_tick_threadsafe)
        hub.call_on_loop(hub.on_shioaji_ready)
        return True
    except Exception as exc:  # noqa: BLE001 — 讓前端看得到失敗原因
        print(f"[ERROR] Shioaji 登入失敗：{exc}", flush=True)
        hub.call_on_loop(hub.set_status, "error", str(exc))
        return False


def _shioaji_worker(hub: MarketHub) -> None:
    """背景執行緒：登入永豐、定期心跳，斷線時重新登入並重新訂閱。"""
    delay = 5
    while not _shioaji_try_connect(hub):
        time.sleep(delay)
        delay = min(delay * 2, 120)

    while True:
        time.sleep(SHIOAJI_HEARTBEAT_SECONDS)
        try:
            shioaji_usage(timeout=5000)
        except Exception as exc:  # noqa: BLE001 — 連線掉了（逾時、ShioajiConnectionError…）
            print(f"[WARN] 永豐心跳失敗：{exc}，準備重新登入", flush=True)
            hub.call_on_loop(hub.set_status, "reconnecting", "永豐重新連線中")
            delay = 5
            while not _shioaji_try_connect(hub):
                time.sleep(delay)
                delay = min(delay * 2, 120)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    store = BarStore(DB_PATH)
    instr = Instruments()
    hub = MarketHub(store, instr)
    hub.bind_loop(asyncio.get_running_loop())
    filler = HistoryFiller(store, instr)
    hub.filler = filler
    stream = binance_client.BinanceStream(hub.on_binance_bar)
    hub.binance = stream
    for symbol in DEFAULT_DAILY_SYMBOLS:
        store.watch(symbol, "shioaji")
        filler.request(symbol, "1d")
        filler.request(symbol, "1m")
    hub.start_recording()  # 台指期大／小／微台持續訂閱 tick，沒開圖也照樣組 1m K
    app.state.hub = hub
    app.state.store = store
    app.state.state_store = StateStore(STATE_PATH)
    tasks = [
        asyncio.create_task(filler.run(), name="history-filler"),
        asyncio.create_task(stream.run(), name="binance-stream"),
    ]
    thread = threading.Thread(target=_shioaji_worker, args=(hub,), daemon=True, name="shioaji")
    thread.start()
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        with contextlib.suppress(Exception):
            await asyncio.gather(*tasks, return_exceptions=True)
        with contextlib.suppress(Exception):
            await hub.shutdown()


app = FastAPI(lifespan=lifespan)


def _sync_broadcast(message: dict[str, Any]) -> None:
    """把狀態變更推給所有 /ws/state 連線（在事件圈上呼叫）。"""
    for queue in list(SYNC_SUBS):
        with contextlib.suppress(Exception):
            queue.put_nowait(message)


def _state_value_problem(key: str, value: Any) -> Optional[str]:
    """檢查狀態文件；有問題回傳錯誤訊息（None 表示沒問題）。"""
    if not key or len(key) > STATE_KEY_MAX_LEN:
        return f"狀態鍵無效（長度需 1–{STATE_KEY_MAX_LEN}）"
    try:
        size = len(json.dumps(value, ensure_ascii=False).encode("utf-8"))
    except (TypeError, ValueError) as exc:
        return f"狀態值不是 JSON：{exc}"
    if size > STATE_VALUE_MAX_BYTES:
        return f"狀態文件過大（{size} bytes > {STATE_VALUE_MAX_BYTES}）"
    return None


@app.get("/bars")
def get_bars_endpoint(
    symbol: str = Query(...),
    timeframe: str = Query("1m"),
    countBack: int = Query(500, ge=1, le=20000),
    before: Optional[int] = Query(None),
    start: Optional[int] = Query(None),
    end: Optional[int] = Query(None),
) -> dict[str, Any]:
    hub: MarketHub = app.state.hub
    symbol = symbol.strip().upper()
    info = hub.instr.resolve(symbol)
    if info is None:
        raise HTTPException(status_code=404, detail=f"未知商品 {symbol}")
    try:
        parse_timeframe(timeframe)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    bars = bars_mod.get_bars(
        hub.store,
        symbol,
        timeframe,
        count_back=countBack,
        before_ms=before,
        start_ms=start,
        end_ms=end,
        tz_name=str(info.get("timeZone") or "Asia/Taipei"),
    )
    # 第一次開這檔商品（台股 / 股票期貨…）：DB 缺歷史就同步補一次，否則圖表會空白
    if hub.filler is not None and hub.filler.ensure_now(symbol, timeframe):
        bars = bars_mod.get_bars(
            hub.store,
            symbol,
            timeframe,
            count_back=countBack,
            before_ms=before,
            start_ms=start,
            end_ms=end,
            tz_name=str(info.get("timeZone") or "Asia/Taipei"),
        )
    hub.request_history(symbol, timeframe)
    return {"symbol": symbol, "timeframe": timeframe, "bars": bars}


@app.get("/search")
def search_endpoint(q: str = Query(""), limit: int = Query(50, ge=1, le=200)) -> list[dict[str, Any]]:
    hub: MarketHub = app.state.hub
    return hub.instr.search(q, limit)


@app.get("/symbol")
def symbol_endpoint(symbol: str = Query(...)) -> dict[str, Any]:
    hub: MarketHub = app.state.hub
    info = hub.instr.resolve(symbol.strip().upper())
    if info is None:
        raise HTTPException(status_code=404, detail=f"未知商品 {symbol}")
    return info


@app.get("/api/usage")
def usage_endpoint() -> dict[str, Any]:
    if not shioaji_ready():
        return {"ready": False}
    try:
        return {"ready": True, **shioaji_usage()}
    except Exception as exc:  # noqa: BLE001
        return {"ready": True, "error": str(exc)}


@app.get("/api/state")
async def state_snapshot_endpoint() -> dict[str, Any]:
    """全部同步文件（初始快照）：{docs: {key: {value, rev, updatedAt, by}}}"""
    store: StateStore = app.state.state_store
    docs = await asyncio.to_thread(store.snapshot)
    return {"docs": docs, "serverTime": int(time.time() * 1000)}


@app.put("/api/state/{key:path}")
async def state_put_endpoint(key: str, payload: dict[str, Any]) -> dict[str, Any]:
    """寫入一份文件（整份覆蓋、最後寫入者贏）；有變更就推播其他裝置。"""
    store: StateStore = app.state.state_store
    if "value" not in payload:
        raise HTTPException(status_code=400, detail="缺少 value")
    value = payload.get("value")
    by = str(payload.get("by") or "")
    problem = _state_value_problem(key, value)
    if problem is not None:
        raise HTTPException(status_code=413 if "過大" in problem else 400, detail=problem)
    doc, changed = await asyncio.to_thread(store.put, key, value, by)
    if changed:
        _sync_broadcast(
            {
                "type": "state",
                "key": key,
                "rev": doc["rev"],
                "updatedAt": doc["updatedAt"],
                "value": doc["value"],
                "origin": by,
            }
        )
    return {"key": key, **doc, "changed": changed}


@app.delete("/api/state/{key:path}")
async def state_delete_endpoint(key: str, by: str = Query("")) -> dict[str, Any]:
    store: StateStore = app.state.state_store
    doc = await asyncio.to_thread(store.delete, key)
    if doc is not None:
        _sync_broadcast({"type": "delete", "key": key, "origin": by})
    return {"key": key, "deleted": doc is not None}


@app.websocket("/ws/market")
async def ws_market(ws: WebSocket, symbol: str = "TXFR1", timeframe: str = "1m") -> None:
    hub: MarketHub = ws.app.state.hub
    symbol = symbol.strip().upper()
    await ws.accept()
    info = hub.instr.resolve(symbol)
    if info is None:
        await ws.send_json({"type": "status", "status": "error", "message": f"未知商品 {symbol}"})
        await ws.close()
        return
    sub = hub.add_subscriber(symbol, timeframe)
    await ws.send_json(hub.hello_message())
    # 沒歷史就補一次（與 /bars 的同步回補共用鎖，不會重複打 API）
    if hub.filler is not None:
        await asyncio.to_thread(hub.filler.ensure_now, symbol, timeframe)
    # 重播該週期最近一根（讓重連後畫面立刻接上）
    with contextlib.suppress(Exception):
        recent = bars_mod.get_bars(
            hub.store, symbol, timeframe, count_back=1, tz_name=str(info.get("timeZone") or "Asia/Taipei")
        )
        for bar in recent:
            await ws.send_json(
                {"type": "bar", "symbol": symbol, "timeframe": timeframe, "bar": bar, "closed": False}
            )

    async def pump() -> None:
        while True:
            await ws.send_json(await sub.queue.get())

    sender = asyncio.create_task(pump())
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        sender.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await sender
        hub.remove_subscriber(sub)


@app.websocket("/ws/state")
async def ws_state(ws: WebSocket, client: str = "") -> None:
    """狀態同步通道：收 {type:'put'|'delete'}，其他裝置有變更就推 {type:'state'|'delete'}。"""
    store: StateStore = ws.app.state.state_store
    await ws.accept()
    queue: "asyncio.Queue[dict[str, Any]]" = asyncio.Queue(maxsize=2000)
    SYNC_SUBS.add(queue)
    queue.put_nowait({"type": "hello", "serverTime": int(time.time() * 1000)})

    async def pump() -> None:
        while True:
            await ws.send_json(await queue.get())

    sender = asyncio.create_task(pump())
    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(msg, dict):
                continue
            kind = msg.get("type")
            if kind == "ping":
                with contextlib.suppress(Exception):
                    queue.put_nowait({"type": "pong", "serverTime": int(time.time() * 1000)})
            elif kind == "put":
                key = str(msg.get("key") or "")
                value = msg.get("value")
                problem = _state_value_problem(key, value)
                if problem is not None:
                    with contextlib.suppress(Exception):
                        queue.put_nowait({"type": "error", "key": key, "message": problem})
                    continue
                doc, changed = await asyncio.to_thread(store.put, key, value, client)
                if changed:
                    _sync_broadcast(
                        {
                            "type": "state",
                            "key": key,
                            "rev": doc["rev"],
                            "updatedAt": doc["updatedAt"],
                            "value": doc["value"],
                            "origin": client,
                        }
                    )
            elif kind == "delete":
                key = str(msg.get("key") or "")
                if not key:
                    continue
                doc = await asyncio.to_thread(store.delete, key)
                if doc is not None:
                    _sync_broadcast({"type": "delete", "key": key, "origin": client})
    except WebSocketDisconnect:
        pass
    finally:
        sender.cancel()
        SYNC_SUBS.discard(queue)
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await sender


if FRONTEND_DIST.exists():
    app.mount("/", StaticFiles(directory=FRONTEND_DIST, html=True), name="frontend")
