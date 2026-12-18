"""商品搜尋與 SymbolInfo 解析（期貨 / 股票期貨 / 台股 / 幣安），不呼叫任何 API。"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional

from server import binance_client, shioaji_client

ROOT = Path(__file__).resolve().parent.parent
BINANCE_SYMBOLS_PATH = ROOT / "data" / "binance_symbols.json"

FUTURES_SESSIONS = [
    {"start": "08:45", "end": "13:45", "days": [1, 2, 3, 4, 5]},
    {"start": "15:00", "end": "05:00", "days": [1, 2, 3, 4, 5]},
]
STOCK_SESSIONS = [{"start": "09:00", "end": "13:30", "days": [1, 2, 3, 4, 5]}]

# 期交所「動態升降單位」（合約 meta 的 tick_rule + tick_basis='price' + dynamic_banding=True）：
# 邊界與 tick 由永豐合約 parquet 的 reference→tick 實測反推：
#   tw_stock_fut_price_band：6.77..8.89→0.01、11.15..44.0→0.05、56.8..90.4→0.1、
#                            111.5..452.0→0.5、569..2186→1、2845..12890→5
#   tw_etf_fut_price_band：  11.04..45.44→0.01、90.65..130.4→0.05
# 2186~2845 之間目前無合約樣本，股票期貨 1 元→5 元的門檻暫定 2500（假設）。
_PRICE_BANDS: dict[str, list[tuple[float, float]]] = {
    "tw_stock_fut_price_band": [
        (10.0, 0.01),
        (50.0, 0.05),
        (100.0, 0.1),
        (500.0, 0.5),
        (2500.0, 1.0),
        (float("inf"), 5.0),
    ],
    "tw_etf_fut_price_band": [(50.0, 0.01), (float("inf"), 0.05)],
}


def _band_tick(rule: str, price: float) -> Optional[float]:
    """依價格帶（階梯式升降單位）算出 tick；未知規則或價格無效回 None。"""
    bands = _PRICE_BANDS.get(rule)
    if not bands or price <= 0:
        return None
    for upper, tick in bands:
        if price < upper:
            return tick
    return None


def _decimals(value: Any) -> int:
    text = ("%f" % float(value)).rstrip("0").rstrip(".")
    if "." not in text:
        return 0
    return len(text.split(".")[1])


class Instruments:
    def __init__(self) -> None:
        meta = shioaji_client.load_contracts()
        self.fut: dict[str, dict[str, Any]] = {r["code"]: r for r in meta["fut"]}
        self.stk: dict[str, dict[str, Any]] = {r["code"]: r for r in meta["stk"]}
        self.stock_futures: dict[str, list[str]] = {}
        for raw in meta["fut"]:
            if raw.get("underlying_kind") == "S" and raw.get("underlying_code"):
                self.stock_futures.setdefault(str(raw["underlying_code"]), []).append(raw["code"])
        self.binance: dict[str, dict[str, Any]] = binance_client.load_symbols()

    # --- 類型判斷 -----------------------------------------------------------

    def source(self, symbol: str) -> Optional[str]:
        if symbol in self.fut or symbol in self.stk:
            return "shioaji"
        if symbol.upper() in self.binance:
            return "binance"
        return None

    def is_stock_future(self, symbol: str) -> bool:
        row = self.fut.get(symbol)
        return bool(row and row.get("underlying_kind") == "S")

    def is_stock(self, symbol: str) -> bool:
        return symbol in self.stk

    def futures_root(self, symbol: str) -> Optional[str]:
        row = self.fut.get(symbol)
        return str(row.get("root")) if row and row.get("root") else None

    def timezone_of(self, symbol: str) -> str:
        return "UTC" if self.source(symbol) == "binance" else "Asia/Taipei"

    # --- SymbolInfo --------------------------------------------------------

    def resolve(self, symbol: str) -> Optional[dict[str, Any]]:
        row = self.fut.get(symbol)
        if row is not None:
            tick = float(row.get("tick") or 1)
            # 股票期貨 / ETF 期貨的升降單位隨價格階梯變動：用 reference 套價格帶，
            # 比 meta 的 tick 可靠（有些合約 meta tick 是空的）
            reference = row.get("reference")
            if reference is not None:
                band = _band_tick(str(row.get("tick_rule") or ""), float(reference))
                if band is not None:
                    tick = band
            is_sf = row.get("underlying_kind") == "S"
            description = str(row.get("name") or symbol)
            if is_sf and row.get("underlying_code"):
                description = f"{description}（{row['underlying_code']}）"
            return {
                "symbol": symbol,
                "description": description,
                "exchange": str(row.get("exchange") or "TAIFEX"),
                "type": "stock_futures" if is_sf else "futures",
                "pricePrecision": _decimals(tick) if tick < 1 else 0,
                "minTick": tick,
                "timeZone": "Asia/Taipei",
                "sessions": FUTURES_SESSIONS,
                "currency": str(row.get("quote_ccy") or "TWD"),
            }

        row = self.stk.get(symbol)
        if row is not None:
            return {
                "symbol": symbol,
                "description": str(row.get("name") or symbol),
                "exchange": str(row.get("exchange") or "TSE"),
                "type": "stock",
                "pricePrecision": 2,
                "minTick": 0.01,
                "timeZone": "Asia/Taipei",
                "sessions": STOCK_SESSIONS,
                "currency": "TWD",
            }

        row = self.binance.get(symbol.upper())
        if row is not None:
            return {
                "symbol": symbol.upper(),
                "description": f"{row.get('baseAsset', symbol)} / {row.get('quoteAsset', 'USDT')}",
                "exchange": "BINANCE",
                "type": "crypto",
                "pricePrecision": int(row.get("pricePrecision", 2)),
                "minTick": float(row.get("minTick", 0.01)),
                "timeZone": "UTC",
                "currency": str(row.get("quoteAsset", "USDT")),
            }
        return None

    # --- 搜尋 --------------------------------------------------------------

    def search(self, query: str, limit: int = 50) -> list[dict[str, Any]]:
        q = (query or "").strip()
        qu = q.upper()
        results: list[tuple[tuple[int, int, int], dict[str, Any]]] = []

        for code, row in self.fut.items():
            name = str(row.get("name") or "")
            if not (qu and qu in code.upper()) and not (q and q in name):
                continue
            priority = 0 if code.endswith("R1") else 1 if code.endswith("R2") else 2
            info = self.resolve(code)
            if info is not None:
                results.append(((priority, len(code), 0), info))

        for code, row in self.stk.items():
            name = str(row.get("name") or "")
            if not (q and (qu in code.upper() or q in name)):
                continue
            priority = 0 if qu == code.upper() else 1
            info = self.resolve(code)
            if info is not None:
                results.append(((10 + priority, len(code), 1), info))
            # 用台股代碼 / 名稱搜尋時，附帶它的股票期貨近月
            for fut_code in sorted(self.stock_futures.get(code, [])):
                if not fut_code.endswith("R1"):
                    continue
                fut_info = self.resolve(fut_code)
                if fut_info is not None:
                    results.append(((12, len(fut_code), 2), fut_info))

        for sym, row in self.binance.items():
            base = str(row.get("baseAsset") or "")
            matched = (qu and qu in sym.upper()) or (q and q.upper() in base.upper())
            if not matched:
                continue
            info = self.resolve(sym)
            if info is not None:
                results.append(((20, len(sym), 3), info))

        results.sort(key=lambda item: item[0])
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        for _prio, info in results:
            sym = info["symbol"]
            if sym in seen:
                continue
            seen.add(sym)
            out.append(
                {
                    "symbol": sym,
                    "description": info.get("description", ""),
                    "type": info.get("type", ""),
                    "exchange": info.get("exchange", ""),
                }
            )
            if len(out) >= limit:
                break
        return out

