"""歷史資料回補：FinMind 日線（2018→，零永豐流量）+ 永豐 kbars 1m + 排程器 + CLI。

用法：
  python -m server.history daily --symbols TXFR1 MXFR1 TMFR1
  python -m server.history daily-1m --symbols TXFR1 MXFR1 TMFR1   # 用 1m 重算期貨全時段日 K（不吃流量）
  python -m server.history m1 --symbols TXFR1 --days 365
  python -m server.history repair --symbols TXFR1 --days 2   # 重抓最近 N 天 1m 補缺分鐘（會用流量）
  python -m server.history usage
"""

from __future__ import annotations

import argparse
import asyncio
import json
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from server import binance_client, finmind_client, shioaji_client
from server.bars import BarStore, parse_timeframe
from server.bars import (
    FUTURES_DAY_MIN_BARS,
    FUTURES_NIGHT_MIN_BARS,
    daily_from_1m,
    is_futures_continuous,
    missing_minute_count,
    missing_minutes,
)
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
# 永豐流量每月 500MB；留 100MB 緩衝給日常 1m 增量，其餘才拿去往前補歷史
USAGE_MIN_REMAINING = 100 * 1024 * 1024
MAX_KBARS_PER_RUN = 40
DEFAULT_M1_DAYS = 30
REPAIR_1M_DAYS = 2  # 即時 tick 漏掉的分鐘，用最近 N 天的 kbars 補
REPAIR_1M_MIN_MISSING = 3  # 近 N 個交易日時段內至少缺這麼多「已收完」的分鐘才去補
REPAIR_1M_COOLDOWN_SECONDS = 600  # 同一商品兩次補缺至少間隔（避免每次開圖都花永豐流量）
REPAIR_1M_STUCK_COOLDOWN_SECONDS = 6 * 3600  # kbars 也沒有那些分鐘（冷門時段無成交）→ 6 小時內不再試
SHIOAJI_DAILY_SOURCE = "SHIOAJI"  # 由永豐 1m（全時段）聚合出來的日 K
DERIVE_RECENT_DAYS = 30  # 排程重算日 K 只看近 N 天 1m，避免每晚全表掃 190 萬列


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
    # 期貨：已由永豐 1m 聚合出全時段日 K 的日子（source=SHIOAJI）不讓 FinMind 的日盤資料蓋回去
    shioaji_days = {
        r["date"] for r in store.get_1d(symbol) if r.get("source") == SHIOAJI_DAILY_SOURCE
    }
    if shioaji_days:
        result = [r for r in result if r["date"] not in shioaji_days]
    store.upsert_1d(symbol, result)
    return len(result)


def derive_daily_from_1m(
    store: BarStore, symbol: str, tz_name: str = "Asia/Taipei", since_days: Optional[int] = None
) -> int:
    """用永豐 1m（夜盤 15:00~05:00 ＋ 日盤 08:45~13:45）聚合期貨「全時段」日 K，寫入 bars_1d（source=SHIOAJI）。

    夜盤、日盤 1m 都完整的交易日直接寫；日盤 1m 有缺（kbars 源資料缺分鐘）但夜盤完整的日子，
    用「夜盤 1m 的開高低＋FinMind 日盤的收/高/低」互補（補不到的才留給 FinMind 日盤）。
    since_days 有給時只讀近 N 天 1m（從台北時間 0 點切，邊界那天夜盤根數不足會自動跳過）；回傳寫入筆數。
    """
    start_ms = None
    if since_days is not None:
        start_day = datetime.now(TAIPEI).date() - timedelta(days=since_days)
        start_ms = int(datetime(start_day.year, start_day.month, start_day.day, tzinfo=TAIPEI).timestamp() * 1000)
    rows = store.get_1m(symbol, start_ms=start_ms)
    if not rows:
        return 0
    existing = {r["date"]: r for r in store.get_1d(symbol)}
    out: list[dict[str, Any]] = []
    for b in daily_from_1m(rows, tz_name):
        night_ok = b["night_bars"] >= FUTURES_NIGHT_MIN_BARS
        if b["day_bars"] >= FUTURES_DAY_MIN_BARS and night_ok:
            out.append(
                {
                    "date": b["date"],
                    "open": b["open"],
                    "high": b["high"],
                    "low": b["low"],
                    "close": b["close"],
                    "volume": b["volume"],
                    "source": SHIOAJI_DAILY_SOURCE,
                }
            )
            continue
        fm = existing.get(b["date"])
        if not night_ok or fm is None or fm.get("source") == SHIOAJI_DAILY_SOURCE:
            continue
        out.append(
            {
                "date": b["date"],
                "open": b["open"],
                "high": max(b["high"], float(fm["high"])),
                "low": min(b["low"], float(fm["low"])),
                "close": float(fm["close"]),
                "volume": b["volume"] + int(fm.get("volume") or 0),
                "source": SHIOAJI_DAILY_SOURCE,
            }
        )
    store.upsert_1d(symbol, out)
    return len(out)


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
    min_remaining: int = USAGE_MIN_REMAINING,
) -> dict[str, Any]:
    """用永豐 kbars 補齊近 days 天的 1m（分段 ≤30 天、每次間隔 1.5 秒、含流量保護）。

    缺的日期由新到舊分塊抓：先確保最近的資料連續，再往更早探；
    某段回空就代表 kbars 沒有更早的資料，記下 meta kbars_earliest:<symbol> 之後不再重複探測。
    """
    if not shioaji_client.is_ready():
        raise RuntimeError("永豐尚未登入")
    today = datetime.now(TAIPEI).date()
    start_day = today - timedelta(days=days)
    earliest_meta = store.meta_get(f"kbars_earliest:{symbol}")
    if earliest_meta:
        start_day = max(start_day, date.fromisoformat(earliest_meta))
    fetched = store.fetched_days(symbol, "1m")
    missing = [d for d in _days_between(start_day, today) if d.isoformat() not in fetched]
    if not missing:
        return {"requests": 0, "bars": 0, "days": 0}
    usage = shioaji_client.usage()
    if usage["remaining_bytes"] < min_remaining:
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
    chunks.reverse()  # 由新到舊

    requests = 0
    bars = 0
    days_done = 0
    earliest_data: Optional[date] = None
    for cs, ce in chunks:
        if requests >= max_requests:
            break
        if requests > 0:
            usage = shioaji_client.usage()
            if usage["remaining_bytes"] < min_remaining:
                if verbose:
                    print(
                        f"[1m] {symbol} 流量剩 {usage['remaining_bytes'] / 1024 / 1024:.1f}MB，停止回補",
                        flush=True,
                    )
                break
        raw = shioaji_client.kbars(symbol, cs.isoformat(), ce.isoformat())
        requests += 1
        if not raw:
            # 這段完全沒資料 → 永豐 kbars 更早的歷史沒有了，記下邊界（之後不再往更早探）
            if earliest_data is None:
                first_ts = store.first_ts_1m(symbol)
                if first_ts is not None:
                    earliest_data = datetime.fromtimestamp(first_ts / 1000, TAIPEI).date()
            if earliest_data is not None:
                store.meta_set(f"kbars_earliest:{symbol}", earliest_data.isoformat())
            if verbose:
                print(
                    f"[1m] {symbol} {cs}~{ce}: 無資料"
                    + (f"，最早可抓到 {earliest_data}" if earliest_data else ""),
                    flush=True,
                )
            break
        rows = [(b["time"], b["open"], b["high"], b["low"], b["close"], b["volume"]) for b in raw]
        store.upsert_1m(symbol, rows)
        chunk_days = [d.isoformat() for d in _days_between(cs, ce)]
        store.mark_days(symbol, "1m", chunk_days)
        bars += len(rows)
        days_done += len(chunk_days)
        first_day = datetime.fromtimestamp(raw[0]["time"] / 1000, TAIPEI).date()
        if earliest_data is None or first_day < earliest_data:
            earliest_data = first_day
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


def repair_1m(
    store: BarStore,
    symbol: str,
    days: int = REPAIR_1M_DAYS,
    min_remaining: int = USAGE_MIN_REMAINING,
) -> int:
    """強制重抓最近 days 天的 1m（不看 fetched_days、也不更新 fetched_days），補回缺的分鐘。

    即時 1m 只由「訂閱中 + 伺服器醒著」的 tick 組出來，睡眠／斷線／沒開圖的分鐘會從缺；
    永豐 kbars 有交易所完整資料，upsert 後缺口就補平。回傳寫入根數。
    """
    if not shioaji_client.is_ready():
        raise RuntimeError("永豐尚未登入")
    usage = shioaji_client.usage()
    if usage["remaining_bytes"] < min_remaining:
        return 0
    today = datetime.now(TAIPEI).date()
    start_day = today - timedelta(days=days)
    raw = shioaji_client.kbars(symbol, start_day.isoformat(), today.isoformat())
    if not raw:
        return 0
    rows = [(b["time"], b["open"], b["high"], b["low"], b["close"], b["volume"]) for b in raw]
    store.upsert_1m(symbol, rows)
    store.log_usage(f"repair_1m:{symbol}", shioaji_client.usage(), f"days={days} bars={len(rows)}")
    return len(rows)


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
        另外會檢查最近幾天 1m 有沒有漏掉的分鐘（睡眠／斷線／沒開圖），有就從 kbars 補回（有冷卻）。
        回傳是否有真的去補。
        """
        did = False
        with self._ensure_lock:
            plan = self._plan(symbol, timeframe, days)
            if plan is not None and self.instr.source(symbol) == "shioaji":
                try:
                    self._run_job(symbol, timeframe, plan[1])
                    did = True
                except Exception as exc:  # noqa: BLE001 — 補不到就讓排程器稍後重試
                    print(f"[history] {symbol} {timeframe} 即時回補失敗: {exc}", flush=True)
            try:
                if self.repair_recent_1m(symbol):
                    did = True
            except Exception as exc:  # noqa: BLE001 — 補缺失敗不影響看盤
                print(f"[history] {symbol} 1m 補缺失敗: {exc}", flush=True)
        return did

    def repair_recent_1m(self, symbol: str, force: bool = False) -> int:
        """最近 REPAIR_1M_DAYS 天的交易時段若有缺 1m 分鐘，就用永豐 kbars 重抓補回。

        只處理期貨連續合約（有日盤＋夜盤時段可判斷缺分鐘）；缺不到 REPAIR_1M_MIN_MISSING 分鐘不補；
        同一商品有冷卻時間，kbars 也補不到（冷門時段無成交、休市日）則拉長冷卻，避免一直花流量。
        kbars 本身也沒有的分鐘記在 meta（repair_1m_absent）裡，之後不再算它缺，免得反覆重抓。
        force=True 時忽略冷卻（清晨排程用）。
        """
        if not is_futures_continuous(symbol) or self.instr.source(symbol) != "shioaji":
            return 0
        if not shioaji_client.is_ready():
            return 0
        now_ts = datetime.now(TAIPEI).timestamp()
        now_ms = int(now_ts * 1000)
        start_ms = now_ms - REPAIR_1M_DAYS * 86_400_000
        absent_key = f"repair_1m_absent:{symbol}"
        absent = set(json.loads(self.store.meta_get(absent_key) or "[]"))
        missing = [ts for ts in missing_minutes(self.store, symbol, start_ms, now_ms) if ts not in absent]
        if len(missing) < REPAIR_1M_MIN_MISSING:
            return 0
        key = f"repair_1m_next_at:{symbol}"
        next_at = self.store.meta_get(key)
        if not force and next_at is not None and now_ts < float(next_at):
            return 0
        stored = 0
        still = missing
        try:
            stored = repair_1m(self.store, symbol, days=REPAIR_1M_DAYS)
            have = {r[0] for r in self.store.get_1m(symbol, end_ms=now_ms, start_ms=start_ms)}
            still = [ts for ts in missing if ts not in have]
        finally:
            wait = REPAIR_1M_COOLDOWN_SECONDS if len(still) < len(missing) else REPAIR_1M_STUCK_COOLDOWN_SECONDS
            self.store.meta_set(key, str(int(now_ts + wait)))
            if still and stored:  # kbars 有回資料、這些分鐘還是沒有 → 上游本來就沒那根
                keep = now_ms - 30 * 86_400_000
                absent = {ts for ts in absent | set(still) if ts >= keep}
                self.store.meta_set(absent_key, json.dumps(sorted(absent)))
        print(
            f"[1m] {symbol} 補缺：缺 {len(missing)} 分鐘 → kbars 重抓 {stored} 根 → "
            f"還缺 {len(still)} 分鐘" + ("（上游也沒有，已記入忽略清單）" if still and stored else ""),
            flush=True,
        )
        return stored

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
        #    期貨先用永豐 1m 重算全時段日 K（含夜盤，不花流量），今日已由 1m 產生就不叫 FinMind；
        #    FinMind 尚未發布今日日線時每小時重試，直到今日 K 棒入庫或 meta 判定完成
        slot = f"{today}:{now.hour}"
        if (now.hour, now.minute) >= (16, 40) and self._last_daily != slot:
            self._last_daily = slot
            for symbol in self._tracked("bars_1d"):
                if symbol in FUTURES_DATA_ID:
                    try:
                        await asyncio.to_thread(
                            derive_daily_from_1m, self.store, symbol, since_days=DERIVE_RECENT_DAYS
                        )
                    except Exception as exc:  # noqa: BLE001
                        print(f"[history] {symbol} 日線(1m) 重算失敗: {exc}", flush=True)
                rows = self.store.get_1d(symbol)
                if rows and rows[-1]["date"] == today:
                    continue
                try:
                    await asyncio.to_thread(self._daily_step, symbol)
                except Exception as exc:  # noqa: BLE001
                    print(f"[history] {symbol} 日線更新失敗: {exc}", flush=True)

        # 4) 清晨（05:05–08:00）1m 增量（補前一交易日）；期貨順手用新 1m 重算全時段日 K
        if (5, 5) <= (now.hour, now.minute) <= (8, 0) and self._last_1m != today:
            self._last_1m = today
            if shioaji_client.is_ready():
                for symbol in self._tracked("bars_1m"):
                    try:
                        await asyncio.to_thread(backfill_1m, self.store, symbol, 5, 3, False)
                    except Exception as exc:  # noqa: BLE001
                        print(f"[history] {symbol} 1m 增量失敗: {exc}", flush=True)
                    # 夜盤剛結束（05:00）：把睡眠／斷線／沒開圖漏掉的分鐘用 kbars 補平
                    try:
                        await asyncio.to_thread(self.repair_recent_1m, symbol, True)
                    except Exception as exc:  # noqa: BLE001
                        print(f"[history] {symbol} 1m 補缺失敗: {exc}", flush=True)
                    if symbol in FUTURES_DATA_ID:
                        try:
                            await asyncio.to_thread(
                                derive_daily_from_1m, self.store, symbol, since_days=DERIVE_RECENT_DAYS
                            )
                        except Exception as exc:  # noqa: BLE001
                            print(f"[history] {symbol} 日線(1m) 重算失敗: {exc}", flush=True)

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
        if symbol in FUTURES_DATA_ID:
            # 期貨日線以永豐 1m 全時段（含夜盤）為準：先用 1m 重算，今日已產生就不用再叫 FinMind
            derive_daily_from_1m(self.store, symbol, since_days=DERIVE_RECENT_DAYS)
            rows = self.store.get_1d(symbol)
            if (
                rows
                and rows[-1]["date"] == today_iso
                and rows[-1].get("source") == SHIOAJI_DAILY_SOURCE
            ):
                self.store.meta_set(key, today_iso)
                return 0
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
    p_m1.add_argument(
        "--min-remaining",
        type=int,
        default=USAGE_MIN_REMAINING // (1024 * 1024),
        help="永豐流量剩餘低於多少 MB 就停（預設 %(default)s）",
    )
    p_d1m = sub.add_parser("daily-1m", help="用永豐 1m（含夜盤）重算期貨全時段日線（不吃流量）")
    p_d1m.add_argument("--symbols", nargs="+", default=DEFAULT_DAILY_SYMBOLS)
    p_repair = sub.add_parser("repair", help="重抓最近 N 天 1m 補缺分鐘（不看 fetched_days，會用流量）")
    p_repair.add_argument("--symbols", nargs="+", default=DEFAULT_DAILY_SYMBOLS)
    p_repair.add_argument("--days", type=int, default=REPAIR_1M_DAYS)
    sub.add_parser("usage", help="印出永豐 api.usage()")
    args = parser.parse_args(argv)

    store = BarStore(ROOT / "data" / "bars.db")
    if args.cmd == "usage":
        shioaji_client.login()
        print(shioaji_client.usage())
        return

    if args.cmd == "daily-1m":
        for symbol in args.symbols:
            count = derive_daily_from_1m(store, symbol)
            print(f"[daily-1m] {symbol}: 寫入 {count} 根全時段日 K")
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
            res = backfill_1m(
                store,
                symbol,
                days=args.days,
                max_requests=args.max_requests,
                min_remaining=args.min_remaining * 1024 * 1024,
            )
            print(f"[1m] {symbol}: {res}")
    elif args.cmd == "repair":
        shioaji_client.login()
        for symbol in args.symbols:
            count = repair_1m(store, symbol, days=args.days)
            print(f"[repair] {symbol}: 最近 {args.days} 天重抓寫入 {count} 根")


if __name__ == "__main__":
    main()

