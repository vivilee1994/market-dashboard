# market-dashboard

多資產看盤面板：FastAPI + WebSocket + SQLite K 線後端，前端用 TradeCanvas `ChartWidget`。
商品來源：永豐 Shioaji（台指期 TXFR1 / 小台 MXFR1 / 微台 TMFR1、股票期貨、台股）與 Binance（USDT 交易對）。

## 安裝

```bash
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
cd frontend && npm install && npm run build && cd ..
```

`.env` 需有 `SHIOAJI_API_KEY` / `SHIOAJI_SECRET_KEY`（`FINMIND_TOKEN` 為選填）。

## 啟動

```bash
.venv/bin/python -m uvicorn server.main:app --host 0.0.0.0 --port 8000
```

- 前端：http://127.0.0.1:8000/ （可用 `?symbol=BTCUSDT&timeframe=4h` 直接開指定商品）
- 排程器會在盤後補 FinMind 日線、清晨補永豐 1m（受每日 500 MB 流量保護）
- 期貨日線（TXFR1 / MXFR1 / TMFR1 等 R1/R2 連續合約）用永豐 1m 聚合「全時段」：夜盤 15:00~05:00 ＋ 日盤 08:45~13:45，夜盤歸下一個交易日（`source=SHIOAJI`）；1m 還沒補到的較早日期才用 FinMind 日盤，盤中/夜盤則以 1m 即時長出成形中的日 K

## 歷史資料 CLI

```bash
.venv/bin/python -m server.history daily --symbols TXFR1 MXFR1 TMFR1   # FinMind 日線（不花永豐流量）
.venv/bin/python -m server.history daily-1m --symbols TXFR1 MXFR1 TMFR1  # 用永豐 1m 重算期貨全時段日 K（不花流量）
.venv/bin/python -m server.history m1 --symbols TXFR1 --days 365      # 永豐 1m 回補（會用流量）
.venv/bin/python -m server.history usage                              # 印出永豐當日流量
```

## API

- `GET /bars?symbol=&timeframe=&countBack=&before=` → `{"bars":[...]}`
- `GET /search?q=&limit=` → `[{"symbol","description","type","exchange"}]`
- `GET /symbol?symbol=` → SymbolInfo（含 minTick / sessions / timeZone）
- `GET /api/usage` → 永豐流量用量
- `WS /ws/market?symbol=&timeframe=` → `status` / `tick` / `bar`

## 對外（手機 / iPad）

`tailscale serve --bg 8000`，之後用 https://your-machine.your-tailnet.ts.net/ 開啟。
