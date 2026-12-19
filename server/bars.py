"""SQLite K 線儲存、即時 1m BarBuilder、多週期聚合。"""

from __future__ import annotations

import re
import sqlite3
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Optional
from zoneinfo import ZoneInfo

_UNIT_MS = {"s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}
_TF_RE = re.compile(r"^(\d+)([smhdwM])$")

# 期貨交易時段（台北時間，分鐘）：日盤 08:45~13:45、夜盤 15:00~隔日 05:00。
# 判斷時邊界放寬（08:00~14:59 算日盤、15:00~05:00 算夜盤），吸掉 08:44 / 13:45 / 05:00 這種邊界 bar。
_FUT_DAY_START_MIN = 8 * 60
_FUT_DAY_END_MIN = 14 * 60 + 59
_FUT_NIGHT_START_MIN = 15 * 60
_FUT_NIGHT_END_MIN = 5 * 60
FUTURES_DAY_MIN_BARS = 250   # 日盤正常約 300 根 1m；低於此視為 1m 不完整
FUTURES_NIGHT_MIN_BARS = 700  # 夜盤 15:00~05:00 正常 840 根（實測 811~840）；低於此視為夜盤缺資料


def parse_timeframe(tf: str) -> tuple[int, str]:
    m = _TF_RE.match(tf or "")
    if not m:
        raise ValueError(f"不支援的週期 {tf!r}")
    return int(m.group(1)), m.group(2)


def _date_start_ms(day: str, tz_name: str) -> int:
    d = date.fromisoformat(day)
    tz = ZoneInfo(tz_name)
    return int(datetime(d.year, d.month, d.day, tzinfo=tz).timestamp() * 1000)


class BarStore:
    def __init__(self, path: str | Path) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS bars_1m(
                    symbol TEXT NOT NULL, ts INTEGER NOT NULL,
                    open REAL, high REAL, low REAL, close REAL, volume INTEGER,
                    PRIMARY KEY(symbol, ts)
                );
                CREATE TABLE IF NOT EXISTS bars_1d(
                    symbol TEXT NOT NULL, date TEXT NOT NULL,
                    open REAL, high REAL, low REAL, close REAL, volume INTEGER, source TEXT,
                    PRIMARY KEY(symbol, date)
                );
                CREATE TABLE IF NOT EXISTS fetched_days(
                    symbol TEXT NOT NULL, tf TEXT NOT NULL, day TEXT NOT NULL,
                    PRIMARY KEY(symbol, tf, day)
                );
                CREATE TABLE IF NOT EXISTS watchlist(symbol TEXT PRIMARY KEY, source TEXT, added_at TEXT);
                CREATE TABLE IF NOT EXISTS usage_log(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, action TEXT,
                    bytes INTEGER, limit_bytes INTEGER, remaining_bytes INTEGER, note TEXT
                );
                CREATE TABLE IF NOT EXISTS rollover(
                    symbol TEXT NOT NULL, date TEXT NOT NULL, target_code TEXT,
                    PRIMARY KEY(symbol, date)
                );
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
                """
            )

    # --- 1m / 1d 寫入 -------------------------------------------------------

    def upsert_1m(self, symbol: str, rows: Iterable[tuple[int, float, float, float, float, int]]) -> None:
        data = [(symbol, *row) for row in rows]
        if not data:
            return
        with self._lock, self._conn:
            self._conn.executemany(
                "INSERT INTO bars_1m(symbol, ts, open, high, low, close, volume) VALUES(?,?,?,?,?,?,?) "
                "ON CONFLICT(symbol, ts) DO UPDATE SET open=excluded.open, high=excluded.high, "
                "low=excluded.low, close=excluded.close, volume=excluded.volume",
                data,
            )

    def upsert_1d(self, symbol: str, rows: Iterable[dict[str, Any]]) -> None:
        data = [
            (
                symbol,
                r["date"],
                float(r["open"]),
                float(r["high"]),
                float(r["low"]),
                float(r["close"]),
                int(r.get("volume") or 0),
                r.get("source") or "",
            )
            for r in rows
        ]
        if not data:
            return
        with self._lock, self._conn:
            self._conn.executemany(
                "INSERT INTO bars_1d(symbol, date, open, high, low, close, volume, source) VALUES(?,?,?,?,?,?,?,?) "
                "ON CONFLICT(symbol, date) DO UPDATE SET open=excluded.open, high=excluded.high, "
                "low=excluded.low, close=excluded.close, volume=excluded.volume, source=excluded.source",
                data,
            )

    # --- 讀取 --------------------------------------------------------------

    def get_1m(
        self, symbol: str, end_ms: Optional[int] = None, start_ms: Optional[int] = None
    ) -> list[tuple[int, float, float, float, float, int]]:
        sql = "SELECT ts, open, high, low, close, volume FROM bars_1m WHERE symbol=?"
        args: list[Any] = [symbol]
        if start_ms is not None:
            sql += " AND ts>=?"
            args.append(int(start_ms))
        if end_ms is not None:
            sql += " AND ts<=?"
            args.append(int(end_ms))
        sql += " ORDER BY ts ASC"
        with self._lock:
            return self._conn.execute(sql, args).fetchall()

    def first_ts_1m(self, symbol: str) -> Optional[int]:
        """此商品最早的 1m 時間（ms）；沒有資料回 None。"""
        with self._lock:
            row = self._conn.execute("SELECT MIN(ts) FROM bars_1m WHERE symbol=?", (symbol,)).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def get_1d(self, symbol: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT date, open, high, low, close, volume, source FROM bars_1d WHERE symbol=? ORDER BY date ASC",
                (symbol,),
            ).fetchall()
        return [
            {"date": r[0], "open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume": r[5], "source": r[6]}
            for r in rows
        ]

    # --- 覆蓋範圍 / 追蹤清單 / 記錄 ------------------------------------------

    def mark_days(self, symbol: str, tf: str, days: Iterable[str]) -> None:
        data = [(symbol, tf, d) for d in days]
        if not data:
            return
        with self._lock, self._conn:
            self._conn.executemany(
                "INSERT OR IGNORE INTO fetched_days(symbol, tf, day) VALUES(?,?,?)", data
            )

    def fetched_days(self, symbol: str, tf: str) -> set[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT day FROM fetched_days WHERE symbol=? AND tf=?", (symbol, tf)
            ).fetchall()
        return {r[0] for r in rows}

    def watch(self, symbol: str, source: str = "") -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR IGNORE INTO watchlist(symbol, source, added_at) VALUES(?,?,?)",
                (symbol, source, datetime.now().isoformat(timespec="seconds")),
            )

    def watchlist(self) -> list[tuple[str, str]]:
        with self._lock:
            rows = self._conn.execute("SELECT symbol, source FROM watchlist ORDER BY added_at").fetchall()
        return [(r[0], r[1] or "") for r in rows]

    def symbols_with_bars(self, table: str) -> list[str]:
        """已有資料的商品（使用者曾開過圖的），供背景增量更新。table 僅限 bars_1m / bars_1d。"""
        if table not in ("bars_1m", "bars_1d"):
            raise ValueError(table)
        with self._lock:
            rows = self._conn.execute(f"SELECT DISTINCT symbol FROM {table}").fetchall()
        return [r[0] for r in rows]

    def log_usage(self, action: str, usage: dict[str, Any], note: str = "") -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO usage_log(at, action, bytes, limit_bytes, remaining_bytes, note) VALUES(?,?,?,?,?,?)",
                (
                    datetime.now().isoformat(timespec="seconds"),
                    action,
                    int(usage.get("bytes", 0)),
                    int(usage.get("limit_bytes", 0)),
                    int(usage.get("remaining_bytes", 0)),
                    note,
                ),
            )

    def record_rollover(self, symbol: str, day: str, target_code: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO rollover(symbol, date, target_code) VALUES(?,?,?) "
                "ON CONFLICT(symbol, date) DO UPDATE SET target_code=excluded.target_code",
                (symbol, day, target_code),
            )

    def meta_get(self, key: str) -> Optional[str]:
        with self._lock:
            row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def meta_set(self, key: str, value: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )


class BarBuilder:
    """把 Tick 聚合成 1m K（記憶體中 + 節流寫入 SQLite）。"""

    def __init__(self, store: BarStore) -> None:
        self.store = store
        self.cur: dict[str, dict[str, Any]] = {}
        self._flushed: dict[str, float] = {}

    def _persist(self, symbol: str, bar: dict[str, Any]) -> None:
        self.store.upsert_1m(
            symbol,
            [(bar["time"], bar["open"], bar["high"], bar["low"], bar["close"], int(bar["volume"]))],
        )
        self._flushed[symbol] = time.time()

    def on_tick(
        self, symbol: str, ts_ms: int, price: float, volume: int
    ) -> tuple[Optional[dict[str, Any]], Optional[dict[str, Any]]]:
        """回傳 (目前這根 1m bar, 剛收盤的上一根 bar)。"""
        bucket = ts_ms - ts_ms % 60_000
        bar = self.cur.get(symbol)
        closed: Optional[dict[str, Any]] = None
        if bar is None or bucket > bar["time"]:
            if bar is not None:
                closed = bar
                self._persist(symbol, bar)
            bar = {
                "time": bucket,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": int(volume),
            }
            self.cur[symbol] = bar
        elif bucket == bar["time"]:
            bar["high"] = max(bar["high"], price)
            bar["low"] = min(bar["low"], price)
            bar["close"] = price
            bar["volume"] += int(volume)
        else:
            return None, None  # 亂序 / 重播
        if closed is not None or time.time() - self._flushed.get(symbol, 0) >= 1.0:
            self._persist(symbol, bar)
        return bar, closed

    def on_bar_1m(self, symbol: str, bar: dict[str, Any], closed: bool) -> None:
        """外部已聚合好的 1m K（例如幣安 kline）直接寫入。"""
        self.cur[symbol] = dict(bar)
        if closed or time.time() - self._flushed.get(symbol, 0) >= 1.0:
            self._persist(symbol, bar)


def merge_minutes(minutes: dict[int, dict[str, Any]], bucket: int) -> Optional[dict[str, Any]]:
    if not minutes:
        return None
    first = minutes[min(minutes)]
    last = minutes[max(minutes)]
    return {
        "time": bucket,
        "open": first["open"],
        "high": max(m["high"] for m in minutes.values()),
        "low": min(m["low"] for m in minutes.values()),
        "close": last["close"],
        "volume": sum(m["volume"] for m in minutes.values()),
    }


def _aggregate_1m(
    rows: list[tuple[int, float, float, float, float, int]], tf_ms: int
) -> list[dict[str, Any]]:
    agg: dict[int, dict[str, Any]] = {}
    for ts, o, h, l, c, v in rows:
        bucket = ts - ts % tf_ms
        cur = agg.get(bucket)
        if cur is None:
            agg[bucket] = {"time": bucket, "open": o, "high": h, "low": l, "close": c, "volume": v or 0}
        else:
            cur["high"] = max(cur["high"], h)
            cur["low"] = min(cur["low"], l)
            cur["close"] = c
            cur["volume"] += v or 0
    return [agg[k] for k in sorted(agg)]


def is_futures_continuous(symbol: str) -> bool:
    """永豐期貨連續合約代碼（TXFR1 / MXFR1 / TMFR1 / 股期 CDFR1…）：有日盤＋夜盤兩個時段。"""
    s = (symbol or "").upper()
    return s.endswith("R1") or s.endswith("R2")


# 實際 1m bar 的時段邊界（含頭尾）：日盤 08:45~13:44、夜盤 15:00~隔日 04:59
_FUT_DAY_FIRST_MIN = 8 * 60 + 45
_FUT_DAY_LAST_MIN = 13 * 60 + 44
_FUT_NIGHT_LAST_MIN = 4 * 60 + 59


def is_futures_session_minute(ts_ms: int, tz_name: str = "Asia/Taipei") -> bool:
    """1m bar 起始時間是否落在台指期交易時段。

    日盤 08:45~13:44（週一~五）、夜盤 15:00~隔日 04:59（週一~五晚上、週二~六凌晨）。
    """
    local = datetime.fromtimestamp(ts_ms / 1000, ZoneInfo(tz_name))
    hm = local.hour * 60 + local.minute
    wd = local.weekday()  # 0=週一 … 5=週六
    if _FUT_DAY_FIRST_MIN <= hm <= _FUT_DAY_LAST_MIN:
        return wd <= 4
    if hm >= _FUT_NIGHT_START_MIN:
        return wd <= 4
    if hm <= _FUT_NIGHT_LAST_MIN:
        return 1 <= wd <= 5  # 週二~週六凌晨（前一晚的夜盤）
    return False


def missing_minutes(
    store: "BarStore",
    symbol: str,
    start_ms: int,
    end_ms: int,
    tz_name: str = "Asia/Taipei",
    grace_ms: int = 60_000,
) -> list[int]:
    """[start_ms, end_ms] 之間，期貨交易時段內 DB 缺少的 1m 分鐘（起始 ts，升冪；休市時段不算缺）。

    只算「已經收完」的分鐘（再多留 grace_ms 緩衝）：還在成形中的當下這分鐘不算，
    否則盤中會一直被判定缺 1 分鐘而重複去抓 kbars。
    """
    have = {r[0] // 60_000 for r in store.get_1m(symbol, end_ms=end_ms, start_ms=start_ms)}
    first = start_ms - start_ms % 60_000
    last = end_ms - 60_000 - grace_ms  # 這之後的分鐘還沒收完，不算缺
    return [
        ts
        for ts in range(first, last + 1, 60_000)
        if ts // 60_000 not in have and is_futures_session_minute(ts, tz_name)
    ]


def missing_minute_count(
    store: "BarStore",
    symbol: str,
    start_ms: int,
    end_ms: int,
    tz_name: str = "Asia/Taipei",
    grace_ms: int = 60_000,
) -> int:
    """missing_minutes 的數量版（只關心有沒有缺口時用）。"""
    return len(missing_minutes(store, symbol, start_ms, end_ms, tz_name, grace_ms))


def _trading_day_of(ts_ms: int, tz_name: str = "Asia/Taipei") -> tuple[date, bool]:
    """1m bar 的起始時間 → (所屬期貨交易日, 是否日盤 bar)。

    夜盤（15:00 起算，到隔日 05:00）歸下一個平日；週五夜盤（含週六凌晨）歸週一。
    """
    local = datetime.fromtimestamp(ts_ms / 1000, ZoneInfo(tz_name))
    hm = local.hour * 60 + local.minute
    if _FUT_DAY_START_MIN <= hm <= _FUT_DAY_END_MIN:
        return local.date(), True
    if hm >= _FUT_NIGHT_START_MIN:
        anchor = local.date()
    elif hm <= _FUT_NIGHT_END_MIN:
        anchor = local.date() - timedelta(days=1)
    else:
        return local.date(), False  # 05:00~08:00 沒盤，保守歸當日
    tday = anchor + timedelta(days=1)
    while tday.weekday() >= 5:
        tday += timedelta(days=1)
    return tday, False


def trading_day_start_ms(ts_ms: int, tz_name: str = "Asia/Taipei") -> int:
    """1m bar 時間 → 所屬交易日的日 K 時間鍵（該交易日 00:00 台北時間的 ms）。"""
    tday, _is_day = _trading_day_of(ts_ms, tz_name)
    return _date_start_ms(tday.isoformat(), tz_name)


def daily_from_1m(
    rows: list[tuple[int, float, float, float, float, int]], tz_name: str = "Asia/Taipei"
) -> list[dict[str, Any]]:
    """把期貨 1m 聚合成「全時段」日 K（夜盤 15:00~05:00 併入下一個交易日，日盤 08:45~13:45 為當日）。

    rows 依 ts 升冪；回傳 [{date, open, high, low, close, volume, day_bars, night_bars}]（依日期升冪）。
    """
    agg: dict[date, dict[str, Any]] = {}
    for ts, o, h, l, c, v in rows:
        tday, is_day = _trading_day_of(ts, tz_name)
        cur = agg.get(tday)
        if cur is None:
            cur = agg[tday] = {
                "date": tday.isoformat(),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": 0,
                "day_bars": 0,
                "night_bars": 0,
                "_first_ts": ts,
                "_last_ts": ts,
            }
        else:
            cur["high"] = max(cur["high"], h)
            cur["low"] = min(cur["low"], l)
            if ts < cur["_first_ts"]:
                cur["_first_ts"] = ts
                cur["open"] = o
            if ts >= cur["_last_ts"]:
                cur["_last_ts"] = ts
                cur["close"] = c
        cur["volume"] += int(v or 0)
        if is_day:
            cur["day_bars"] += 1
        else:
            cur["night_bars"] += 1
    # 只有夜盤的日子（例如隔天是假日：夜盤有成交卻沒有日盤）→ 併入下一個真的有日盤的交易日；
    # 後面沒有日盤了（＝目前成形中的夜盤）就自己一根。
    day_dates = [d for d in sorted(agg) if agg[d]["day_bars"] >= FUTURES_DAY_MIN_BARS]
    for d in sorted(agg):
        row = agg.get(d)
        if row is None or row["day_bars"] > 0:
            continue
        nxt = next((x for x in day_dates if x > d), None)
        if nxt is None:
            continue
        target = agg[nxt]
        if row["_first_ts"] < target["_first_ts"]:
            target["_first_ts"] = row["_first_ts"]
            target["open"] = row["open"]
        target["high"] = max(target["high"], row["high"])
        target["low"] = min(target["low"], row["low"])
        target["volume"] += row["volume"]
        target["night_bars"] += row["night_bars"]
        agg.pop(d)
    out: list[dict[str, Any]] = []
    for tday in sorted(agg):
        row = agg[tday]
        row.pop("_first_ts")
        row.pop("_last_ts")
        out.append(row)
    return out


def _overlay_live_daily(
    store: BarStore, rows: list[dict[str, Any]], symbol: str, tz_name: str
) -> list[dict[str, Any]]:
    """期貨日線：用最近幾天的 1m（含夜盤）重算全時段日 K，覆蓋完整的日子並補上成形中的那一根。"""
    end_ms = int(time.time() * 1000)
    # 16 天窗口：要蓋過週末與最長假期（春節），才抓得到成形中交易日的夜盤起點
    minutes = store.get_1m(symbol, end_ms=end_ms, start_ms=end_ms - 16 * 86_400_000)
    if not minutes:
        return rows
    live = daily_from_1m(minutes, tz_name)
    if not live:
        return rows
    by_date = {r["date"]: r for r in rows}
    newest = live[-1]["date"]  # 最後一個交易日＝目前成形中的日 K（盤中或夜盤）
    for b in live:
        complete = b["day_bars"] >= FUTURES_DAY_MIN_BARS and b["night_bars"] >= FUTURES_NIGHT_MIN_BARS
        if not complete and b["date"] != newest:
            continue  # 舊日 1m 不完整 → 保留原本那根日 K（FinMind 日盤）
        by_date[b["date"]] = {
            "date": b["date"],
            "open": b["open"],
            "high": b["high"],
            "low": b["low"],
            "close": b["close"],
            "volume": b["volume"],
            "source": "SHIOAJI",
        }
    return [by_date[k] for k in sorted(by_date)]


def _daily_bucket_key(day: date, n: int, unit: str) -> date:
    if unit == "w":
        iso = day.isocalendar()
        return date.fromisocalendar(iso[0], iso[1], 1)
    if unit == "M":
        return date(day.year, day.month, 1)
    # n 天一根
    idx = day.toordinal() // max(n, 1)
    return date.fromordinal(idx * max(n, 1))


def _aggregate_daily(
    rows: list[dict[str, Any]], timeframe: str, tz_name: str
) -> list[dict[str, Any]]:
    n, unit = parse_timeframe(timeframe)
    if unit == "d" and n == 1:
        return [
            {
                "time": _date_start_ms(r["date"], tz_name),
                "open": r["open"],
                "high": r["high"],
                "low": r["low"],
                "close": r["close"],
                "volume": r["volume"],
            }
            for r in rows
        ]
    agg: dict[date, dict[str, Any]] = {}
    for r in rows:
        day = date.fromisoformat(r["date"])
        key = _daily_bucket_key(day, n, unit)
        cur = agg.get(key)
        if cur is None:
            agg[key] = {
                "time": int(datetime(key.year, key.month, key.day, tzinfo=ZoneInfo(tz_name)).timestamp() * 1000),
                "open": r["open"],
                "high": r["high"],
                "low": r["low"],
                "close": r["close"],
                "volume": r["volume"],
            }
        else:
            cur["high"] = max(cur["high"], r["high"])
            cur["low"] = min(cur["low"], r["low"])
            cur["close"] = r["close"]
            cur["volume"] += r["volume"]
    return [agg[k] for k in sorted(agg)]


def get_bars(
    store: BarStore,
    symbol: str,
    timeframe: str,
    count_back: int = 500,
    before_ms: Optional[int] = None,
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
    tz_name: str = "Asia/Taipei",
) -> list[dict[str, Any]]:
    """回傳 [{time, open, high, low, close, volume}]，時間升冪。"""
    n, unit = parse_timeframe(timeframe)
    if unit in ("s",):
        raise ValueError(f"不支援的週期 {timeframe!r}")
    if unit in ("m", "h"):
        tf_ms = n * _UNIT_MS[unit]
        end_ts = before_ms - 1 if before_ms is not None else end_ms
        if end_ts is None:
            end_ts = int(time.time() * 1000)
        lower = None
        if count_back and count_back > 0:
            lower = end_ts - max(count_back * tf_ms * 4, tf_ms * 4)
            if start_ms is not None:
                lower = max(lower, start_ms)
        elif start_ms is not None:
            lower = start_ms
        q_lower = max(lower, start_ms) if (lower is not None and start_ms is not None) else (lower if lower is not None else start_ms)
        while True:
            rows = store.get_1m(symbol, end_ms=end_ts, start_ms=q_lower)
            bars = _aggregate_1m(rows, tf_ms)
            # 若視窗估太小導致不足 countBack → 視窗往回加倍重查（不再整表全載）
            if not (count_back and count_back > 0 and len(bars) < count_back and start_ms is None):
                break
            first_ts = store.first_ts_1m(symbol)
            if first_ts is None or q_lower is None or q_lower <= first_ts:
                break
            step = max(count_back * tf_ms * 4, tf_ms * 4)
            q_lower = max(first_ts, q_lower - max(step, end_ts - q_lower))
        if before_ms is not None:
            bars = [b for b in bars if b["time"] < before_ms]
        if start_ms is not None:
            bars = [b for b in bars if b["time"] >= start_ms]
        if end_ms is not None:
            bars = [b for b in bars if b["time"] <= end_ms]
        if count_back and count_back > 0:
            bars = bars[-count_back:]
        return bars

    if unit in ("d", "w", "M"):
        rows = store.get_1d(symbol)
        if is_futures_continuous(symbol):
            rows = _overlay_live_daily(store, rows, symbol, tz_name)  # 期貨：1m 全時段（含夜盤）＋成形中的日 K
        bars = _aggregate_daily(rows, timeframe, tz_name)
        if before_ms is not None:
            bars = [b for b in bars if b["time"] < before_ms]
        if start_ms is not None:
            bars = [b for b in bars if b["time"] >= start_ms]
        if end_ms is not None:
            bars = [b for b in bars if b["time"] <= end_ms]
        if count_back and count_back > 0:
            bars = bars[-count_back:]
        return bars

    raise ValueError(f"不支援的週期 {timeframe!r}")


