"""歷史資料回補：FinMind 日線（2018→，零永豐流量）+ 永豐 kbars 1m + 排程器 + CLI。

用法：
  python -m server.history daily --symbols TXFR1 MXFR1 TMFR1
  python -m server.history m1 --symbols TXFR1 --days 365
  python -m server.history usage
"""

from __future__ import annotations

import argparse
import asyncio
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from server import binance_client, finmind_client, shioaji_client
from server.bars import BarStore, parse_timeframe
from server.instruments import Instruments

ROOT = Path(__file__).resolve().parent.parent
TAIPEI = ZoneInfo("Asia/Taipei")

FUTURES_DATA_ID = {"TXFR1": "TX", "MXFR1": "MTX", "TMFR1": "TMF"}
TMF_LISTING_DATE = date(2024, 7, 29)
DEFAULT_DAILY_SYMBOLS = ["TXFR1", "MXFR1", "TMFR1"]
DAILY_START = "2018-01-01"

CHUNK_DAYS_1D = 730
CHUNK_DAYS_1M = 30
SLEEP_BETWEEN_KBARS = 1.5
USAGE_MIN_REMAINING = 300 * 1024 * 1024
MAX_KBARS_PER_RUN = 40
DEFAULT_M1_DAYS = 30


# ---------------------------------------------------------------------------
# FinMind 日線
# ---------------------------------------------------------------------------

_daily_raw_cache: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}


def _fetch_daily_raw(dataset: str, data_id: str, start: date, end: date) -> list[dict[str, Any]]:
    key = (dataset, data_id, start.isoformat(), end.isoformat())
    cached = _daily_raw_cache.get(key)
    if cached is not None:
        return cached
    out: list[dict[str, Any]] = []
    cur = start
    while cur <= end:
        nxt = min(end, cur + timedelta(days=CHUNK_DAYS_1D - 1))
        out.extend(
            finmind_client.fetch(dataset, data_id=data_id, start_date=cur.isoformat(), end_date=nxt.isoformat())
        )
        cur = nxt + timedelta(days=1)
    _daily_raw_cache[key] = out
    return out


def third_wednesday(year: int, month: int) -> date:
    first = date(year, month, 1)
    offset = (2 - first.weekday()) % 7  # 週三 = 2
    return first + timedelta(days=offset + 14)


def select_near_month(day: date, candidates: dict[str, dict[str, Any]]) -> Optional[dict[str, Any]]:
    """從當日各月份契約中選近月：結算日（第三個週三）>= 當日者取最近；否則取成交量最大。"""
    best: Optional[tuple[date, dict[str, Any]]] = None
    for cd, row in candidates.items():
        if len(cd) != 6 or not cd.isdigit():
            continue
        expiry = third_wednesday(int(cd[:4]), int(cd[4:6]))
        if expiry >= day and (best is None or expiry < best[0]):
            best = (expiry, row)
    if best is not None:
        return best[1]
    if candidates:
        return max(candidates.values(), key=lambda r: float(r.get("volume") or 0))
    return None


def futures_daily_from_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_day: dict[str, dict[str, dict[str, Any]]] = {}
    for r in rows:
        if r.get("trading_session") != "position":
            continue
        cd = str(r.get("contract_date") or "")
        if len(cd) != 6 or not cd.isdigit():
            continue  # 週小台（201801W1）與價差組合（201801/201802）排除
        by_day.setdefault(str(r["date"]), {})[cd] = r
    out: list[dict[str, Any]] = []
    for day_str in sorted(by_day):
        row = select_near_month(date.fromisoformat(day_str), by_day[day_str])
        if row is None:
            continue
        out.append(
            {
                "date": day_str,
                "open": float(row["open"]),
                "high": float(row["max"]),
                "low": float(row["min"]),
                "close": float(row["close"]),
                "volume": int(row.get("volume") or 0),
                "source": str(row.get("futures_id") or ""),
            }
        )
    return out


def stock_daily_from_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in rows:
        # FinMind TaiwanStockPrice 欄位是小寫 open/max/min/close（舊格式大寫 Open/Max/Min/Close）
        try:
            o = float(r["Open"] if r.get("Open") is not None else r["open"])
            h = float(r["Max"] if r.get("Max") is not None else r["max"])
            l = float(r["Min"] if r.get("Min") is not None else r["min"])
            c = float(r["Close"] if r.get("Close") is not None else r["close"])
        except (KeyError, TypeError, ValueError):
            continue
        if o <= 0 or c <= 0:
            continue  # 停牌日 FinMind 回 0
        out.append(
            {
                "date": r["date"],
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": int(r.get("Trading_Volume") or 0),
                "source": "TWSE",
            }
        )
    return out


def fetch_daily(store: BarStore, instr: Instruments, symbol: str, start_date: str, end_date: str) -> int:
    """抓取並寫入日線（FinMind），回傳寫入筆數。TMFR1 在 2024-07-29 前用 TX 日線代用。"""
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    if end < start:
        return 0
    result: list[dict[str, Any]] = []
    if symbol in FUTURES_DATA_ID:
        if symbol == "TMFR1":
            if start < TMF_LISTING_DATE:
                proxy_end = min(end, TMF_LISTING_DATE - timedelta(days=1))
                for row in futures_daily_from_rows(_fetch_daily_raw("TaiwanFuturesDaily", "TX", start, proxy_end)):
                    row["source"] = "TX_PROXY"
                    result.append(row)
            if end >= TMF_LISTING_DATE:
                real_start = max(start, TMF_LISTING_DATE)
                result.extend(
                    futures_daily_from_rows(_fetch_daily_raw("TaiwanFuturesDaily", "TMF", real_start, end))
                )
        else:
            data_id = FUTURES_DATA_ID[symbol]
            result = futures_daily_from_rows(_fetch_daily_raw("TaiwanFuturesDaily", data_id, start, end))
    elif instr.is_stock_future(symbol):
        root = instr.futures_root(symbol)
        if not root:
            raise RuntimeError(f"{symbol} 找不到期貨 root")
        result = futures_daily_from_rows(_fetch_daily_raw("TaiwanFuturesDaily", root, start, end))
    elif instr.is_stock(symbol):
        result = stock_daily_from_rows(_fetch_daily_raw("TaiwanStockPrice", symbol, start, end))
    else:
        raise ValueError(f"不支援日線回補的商品 {symbol}")
    store.upsert_1d(symbol, result)
    return len(result)


# ---------------------------------------------------------------------------
# 永豐 kbars 1m
# ---------------------------------------------------------------------------


def _days_between(start: date, end: date) -> list[date]:
    out: list[date] = []
    cur = start
    while cur <= end:
        out.append(cur)
        cur += timedelta(days=1)
    return out


def backfill_1m(
    store: BarStore,
    symbol: str,
    days: int = 365,
    max_requests: int = MAX_KBARS_PER_RUN,
    verbose: bool = True,
) -> dict[str, Any]:
    """用永豐 kbars 補齊近 days 天的 1m（分段 ≤30 天、每次間隔 1.5 秒、含流量保護）。"""
    if not shioaji_client.is_ready():
        raise RuntimeError("永豐尚未登入")
    today = datetime.now(TAIPEI).date()
    start_day = today - timedelta(days=days)
    fetched = store.fetched_days(symbol, "1m")
    missing = [d for d in _days_between(start_day, today) if d.isoformat() not in fetched]
    if not missing:
        return {"requests": 0, "bars": 0, "days": 0}
    usage = shioaji_client.usage()
    if usage["remaining_bytes"] < USAGE_MIN_REMAINING:
        raise RuntimeError(
            f"永豐流量剩餘 {usage['remaining_bytes'] / 1024 / 1024:.1f}MB，低於保護值，停止回補"
        )
    chunks: list[tuple[date, date]] = []
    cur_start = cur_end = missing[0]
    for d in missing[1:]:
        if d == cur_end + timedelta(days=1) and (d - cur_start).days < CHUNK_DAYS_1M:
            cur_end = d
        else:
            chunks.append((cur_start, cur_end))
            cur_start = cur_end = d
    chunks.append((cur_start, cur_end))

    requests = 0
    bars = 0
    days_done = 0
    for cs, ce in chunks[:max_requests]:
        raw = shioaji_client.kbars(symbol, cs.isoformat(), ce.isoformat())
        rows = [(b["time"], b["open"], b["high"], b["low"], b["close"], b["volume"]) for b in raw]
        store.upsert_1m(symbol, rows)
        chunk_days = [d.isoformat() for d in _days_between(cs, ce)]
        store.mark_days(symbol, "1m", chunk_days)
        requests += 1
        bars += len(rows)
        days_done += len(chunk_days)
        if verbose:
            print(
                f"[1m] {symbol} {cs}~{ce}: {len(rows)} 根（第 {requests} 次請求）",
                flush=True,
            )
        time.sleep(SLEEP_BETWEEN_KBARS)
    usage_after = shioaji_client.usage()
    store.log_usage(
        f"kbars:{symbol}",
        usage_after,
        f"days={days} requests={requests} bars={bars}",
    )
    return {"requests": requests, "bars": bars, "days": days_done, "usage": usage_after}


# ---------------------------------------------------------------------------
# 排程器（server 內的背景任務）
# ---------------------------------------------------------------------------


class HistoryFiller:
    """盤後補日線、清晨補 1m、UI 開啟商品時補缺；永豐 kbars 只在安靜時段跑。"""

    def __init__(self, store: BarStore, instr: Instruments) -> None:
        self.store = store
        self.instr = instr
        self._pending: list[tuple[str, str, Optional[int]]] = []
        self._queued: set[str] = set()
        self._binance_pending: set[str] = set()
        self._last_daily: Optional[str] = None
        self._last_1m: Optional[str] = None
        self._wake = asyncio.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ensure_lock = threading.Lock()

    def _notify(self) -> None:
        """立刻喚醒主迴圈（request 可能來自 threadpool 執行緒）。"""
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._wake.set)

    # --- 排入需求 -----------------------------------------------------------

    def _plan(self, symbol: str, timeframe: str, days: Optional[int]) -> Optional[tuple[str, Optional[int]]]:
        """判斷此商品此週期是否需要回補永豐歷史；回傳 ('1m'|'1d', 天數)，不需回補回 None。"""
        src = self.instr.source(symbol)
        if src is None or src == "binance":
            return None
        try:
            _n, unit = parse_timeframe(timeframe)
        except ValueError:
            return None
        if unit in ("m", "h"):
            today = datetime.now(TAIPEI).date()
            recent = {(today - timedelta(days=k)).isoformat() for k in (1, 2)}
            if recent.issubset(self.store.fetched_days(symbol, "1m")):
                return None
            return "1m", days or DEFAULT_M1_DAYS
        if unit in ("d", "w", "M"):
            today = datetime.now(TAIPEI).date().isoformat()
            if self.store.meta_get(f"daily:{symbol}") == today:
                return None
            return "1d", None
        return None

    def ensure_now(self, symbol: str, timeframe: str, days: Optional[int] = None) -> bool:
        """同步版 request（/bars 用）：缺歷史就立刻補，讓第一次開啟的商品不會空白。

        日線走 FinMind（不花永豐流量）；分鐘線走永豐 kbars（30 天 1 次請求，含流量保護）。
        回傳是否有真的去補。
        """
        with self._ensure_lock:
            plan = self._plan(symbol, timeframe, days)
            if plan is None or self.instr.source(symbol) != "shioaji":
                return False
            try:
                self._run_job(symbol, timeframe, plan[1])
                return True
            except Exception as exc:  # noqa: BLE001 — 補不到就讓排程器稍後重試
                print(f"[history] {symbol} {timeframe} 即時回補失敗: {exc}", flush=True)
                return False

    def request(self, symbol: str, timeframe: str, days: Optional[int] = None) -> None:
        """由 /bars 或 WS 連線呼叫（必須在 event loop 執行緒）。"""
        src = self.instr.source(symbol)
        if src is None:
            return
        if src == "binance":
            last = self.store.meta_get(f"binance_1m:{symbol}")
            if last is not None and int(time.time() * 1000) - int(last) < 12 * 3600 * 1000:
                return
            self._binance_pending.add(symbol)
            self._notify()
            return
        plan = self._plan(symbol, timeframe, days)
        if plan is None:
            return
        key = f"{symbol}:{plan[0]}"
        if key in self._queued:
            return
        self._queued.add(key)
        self._pending.append((symbol, timeframe, plan[1]))
        self._notify()

    @staticmethod
    def _allowed(now: datetime) -> bool:
        """永豐 kbars 安靜時段：05:05–08:00 或週末。"""
        hm = (now.hour, now.minute)
        return (5, 5) <= hm <= (8, 0) or now.weekday() >= 5

    # --- 主迴圈 -------------------------------------------------------------

    async def run(self) -> None:
        self._loop = asyncio.get_running_loop()
        while True:
            self._wake.clear()
            try:
                await self._step()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                print(f"[history] 排程錯誤: {exc}", flush=True)
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=60)
            except asyncio.TimeoutError:
                pass

    async def _step(self) -> None:
        now = datetime.now(TAIPEI)
        today = now.date().isoformat()

        # 1) 幣安（不吃永豐流量）：立即補
        for symbol in list(self._binance_pending):
            self._binance_pending.discard(symbol)
            try:
                res = await asyncio.to_thread(binance_client.ensure_history, self.store, symbol, 30)
                print(f"[binance] {symbol} 歷史補齊 {res}", flush=True)
            except Exception as exc:  # noqa: BLE001
                print(f"[binance] {symbol} 補歷史失敗: {exc}", flush=True)

        # 2) 處理 UI 排入的回補：日線（FinMind，不花永豐流量）任何時候都補；
        #    1m kbars 只在安靜時段且永豐已登入時補
        kbar_ok = self._allowed(now) and shioaji_client.is_ready()
        for idx, (symbol, timeframe, job_days) in enumerate(list(self._pending)):
            unit = parse_timeframe(timeframe)[1]
            if unit in ("m", "h") and not kbar_ok:
                continue
            self._pending.pop(idx)
            try:
                await asyncio.to_thread(self._run_job, symbol, timeframe, job_days)
            except Exception as exc:  # noqa: BLE001
                print(f"[history] {symbol} {timeframe} 回補失敗: {exc}", flush=True)
            finally:
                self._queued.discard(f"{symbol}:1m")
                self._queued.discard(f"{symbol}:1d")
            break

        # 3) 盤後（>=16:40）日線增量（追蹤清單＋所有曾開過圖、DB 已有日線的永豐商品）；
        #    FinMind 尚未發布今日日線時每小時重試，直到今日 K 棒入庫或 meta 判定完成
        slot = f"{today}:{now.hour}"
        if (now.hour, now.minute) >= (16, 40) and self._last_daily != slot:
            self._last_daily = slot
            for symbol in self._tracked("bars_1d"):
                rows = self.store.get_1d(symbol)
                if rows and rows[-1]["date"] == today:
                    continue
                try:
                    await asyncio.to_thread(self._daily_step, symbol)
                except Exception as exc:  # noqa: BLE001
                    print(f"[history] {symbol} 日線更新失敗: {exc}", flush=True)

        # 4) 清晨（05:05–08:00）1m 增量（補前一交易日）
        if (5, 5) <= (now.hour, now.minute) <= (8, 0) and self._last_1m != today:
            self._last_1m = today
            if shioaji_client.is_ready():
                for symbol in self._tracked("bars_1m"):
                    try:
                        await asyncio.to_thread(backfill_1m, self.store, symbol, 5, 3, False)
                    except Exception as exc:  # noqa: BLE001
                        print(f"[history] {symbol} 1m 增量失敗: {exc}", flush=True)

    def _tracked(self, table: str) -> list[str]:
        """背景更新對象：watchlist ∪ DB 已有資料的商品，僅永豐商品。"""
        out: list[str] = []
        for symbol, _src in self.store.watchlist():
            if symbol not in out:
                out.append(symbol)
        for symbol in self.store.symbols_with_bars(table):
            if symbol not in out:
                out.append(symbol)
        return [s for s in out if self.instr.source(s) == "shioaji"]

    def _run_job(self, symbol: str, timeframe: str, days: Optional[int]) -> None:
        _n, unit = parse_timeframe(timeframe)
        if unit in ("m", "h"):
            res = backfill_1m(self.store, symbol, days or DEFAULT_M1_DAYS, MAX_KBARS_PER_RUN, True)
            print(f"[history] {symbol} 1m 補齊 {res['bars']} 根/{res['requests']} 次", flush=True)
        else:
            self._daily_step(symbol)

    def _daily_step(self, symbol: str, force: bool = False) -> int:
        key = f"daily:{symbol}"
        now = datetime.now(TAIPEI)
        today = now.date()
        today_iso = today.isoformat()
        if force or self.store.meta_get(key) is None:
            n = fetch_daily(self.store, self.instr, symbol, DAILY_START, today_iso)
            self.store.meta_set(key, today_iso)
            print(f"[history] {symbol} 日線回補 {n} 筆", flush=True)
            return n
        n = fetch_daily(
            self.store,
            self.instr,
            symbol,
            (today - timedelta(days=10)).isoformat(),
            today_iso,
        )
        rows = self.store.get_1d(symbol)
        last = rows[-1]["date"] if rows else ""
        gap = (today - date.fromisoformat(last)).days if last else 999
        if (
            last == today_iso  # 今日 K 棒已入庫
            or now.weekday() >= 5  # 週末不開盤
            or (now.hour, now.minute) < (16, 40)  # 尚未收盤，今日資料本來就還沒有
            or gap > 5  # 資料停在多日前（停牌／無此商品）→ 不再重試
        ):
            self.store.meta_set(key, today_iso)
        else:
            # 盤後但 FinMind 尚未發布今日日線：meta 留在最新資料日，稍後排程或下次開圖會再補
            self.store.meta_set(key, last or today_iso)
        if n:
            print(f"[history] {symbol} 日線增量 {n} 筆（最新 {last}）", flush=True)
        return n


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m server.history")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_daily = sub.add_parser("daily", help="FinMind 日線回補（不用永豐流量）")
    p_daily.add_argument("--symbols", nargs="+", default=DEFAULT_DAILY_SYMBOLS)
    p_daily.add_argument("--start", default=DAILY_START)
    p_daily.add_argument("--end", default=None)
    p_m1 = sub.add_parser("m1", help="永豐 kbars 1m 回補（會用流量）")
    p_m1.add_argument("--symbols", nargs="+", required=True)
    p_m1.add_argument("--days", type=int, default=365)
    p_m1.add_argument("--max-requests", type=int, default=MAX_KBARS_PER_RUN)
    sub.add_parser("usage", help="印出永豐 api.usage()")
    args = parser.parse_args(argv)

    store = BarStore(ROOT / "data" / "bars.db")
    if args.cmd == "usage":
        shioaji_client.login()
        print(shioaji_client.usage())
        return

    instr = Instruments()
    if args.cmd == "daily":
        end = args.end or datetime.now(TAIPEI).date().isoformat()
        for symbol in args.symbols:
            count = fetch_daily(store, instr, symbol, args.start, end)
            print(f"[daily] {symbol} {args.start}~{end}: {count} 筆")
    elif args.cmd == "m1":
        shioaji_client.login()
        for symbol in args.symbols:
            res = backfill_1m(store, symbol, days=args.days, max_requests=args.max_requests)
            print(f"[1m] {symbol}: {res}")


if __name__ == "__main__":
    main()

