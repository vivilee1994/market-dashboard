# market-dashboard

多資產看盤面板：FastAPI + WebSocket + SQLite K 線後端，前端使用 [TradeCanvas](https://tradecanvas.dev/) `ChartWidget`。

- 商品來源：永豐 Shioaji（台指期 TXFR1 / 小台 MXFR1 / 微台 TMFR1、股票期貨、台股）與 Binance（USDT 交易對）
- 歷史日線：FinMind（台股／期貨）＋ 永豐 1m 聚合（期貨全時段）
- 功能：1m 即時 K 線與多時間框架、跨裝置同步（畫圖／指標／版面，`/api/state` + `/ws/state`）、手機／iPad 可用

> ⚠️ 這是個人研究用的看盤工具，**沒有任何帳號認證**：任何連得到 server 的人都能看、也能改畫圖。請只在本機或自己的內網／Tailscale 使用，不要直接公開到網際網路。

## 需求

- macOS 或 Linux（**Windows 不支援**：`shioaji` 套件沒有 Windows 版）
- Python 3.12
- Node.js 20+（只有要建置前端時需要）
- 自己的**永豐金證券 Shioaji API Key / Secret**（見下方）

## 快速開始

```bash
git clone https://github.com/<你的帳號>/market-dashboard.git
cd market-dashboard
cp .env.example .env    # 填入 SHIOAJI_API_KEY / SHIOAJI_SECRET_KEY
./scripts/setup.sh      # 建立 .venv、安裝套件、建置前端、產生桌面啟動器（macOS）
.venv/bin/python -m uvicorn server.main:app --host 127.0.0.1 --port 8000
```

打開 http://127.0.0.1:8000/ （加 `?symbol=BTCUSDT&timeframe=4h` 可直接開指定商品）。

手動安裝、開機自動啟動、手機／iPad 連線、疑難排解等詳細步驟見 [SETUP.md](SETUP.md)。

### 取得 Shioaji API Key

本專案只讀取行情、不下單，**不需要 CA 憑證**。申請 API Key 需要：

1. **永豐金證券（SinoPac Securities）證券帳戶**（沒有可線上開戶：[Open Account](https://sinotrade.github.io/tutor/prepare/open_account/)）
2. 到永豐金證券個人化服務的 **API 管理頁 → Add API KEY**（需手機／Email 兩階段驗證），權限勾選 **Market / Data**（步驟：[Token & Certificate](https://sinotrade.github.io/tutor/prepare/token/)）
3. 新戶依規定需簽署 API 文件並在模擬環境通過測試才能使用正式環境（[API Signing and Test](https://sinotrade.github.io/tutor/prepare/terms/)）

拿到 Key 後填入 `.env`：

```bash
SHIOAJI_API_KEY=your_api_key
SHIOAJI_SECRET_KEY=your_secret_key
FINMIND_TOKEN=          # 選填
```

- 同一組 key 不要同時在多台機器登入（可能互相踢掉）；每位使用者請用**自己的** key。
- `FINMIND_TOKEN` 是選填；沒有 token 也能抓 FinMind 日線，但流量限制較嚴。

## 資料行為

- 排程器會在盤後補 FinMind 日線、清晨補永豐 1m（受每日 500 MB 流量保護）
- 期貨日線（TXFR1 / MXFR1 / TMFR1 等 R1/R2 連續合約）用永豐 1m 聚合「全時段」：夜盤 15:00~05:00 ＋ 日盤 08:45~13:45，夜盤歸下一個交易日（`source=SHIOAJI`）；1m 還沒補到的較早日期才用 FinMind 日盤，盤中/夜盤則以 1m 即時長出成形中的日 K
- K 線存在 `data/bars.db`（SQLite，不會進 git）；第一次開圖會自行回補

## 歷史資料 CLI

```bash
.venv/bin/python -m server.history daily --symbols TXFR1 MXFR1 TMFR1    # FinMind 日線（不花永豐流量）
.venv/bin/python -m server.history daily-1m --symbols TXFR1 MXFR1 TMFR1  # 用永豐 1m 重算期貨全時段日 K（不花流量）
.venv/bin/python -m server.history m1 --symbols TXFR1 --days 365        # 永豐 1m 回補（會用流量）
.venv/bin/python -m server.history usage                                # 印出永豐當日流量
```

## API

- `GET /bars?symbol=&timeframe=&countBack=&before=` → `{"bars":[...]}`
- `GET /search?q=&limit=` → `[{"symbol","description","type","exchange"}]`
- `GET /symbol?symbol=` → SymbolInfo（含 minTick / sessions / timeZone）
- `GET /api/usage` → 永豐流量用量
- `GET /api/state`、`PUT /api/state/{key}`、`DELETE /api/state/{key}` → 跨裝置同步的畫圖／設定文件
- `WS /ws/market?symbol=&timeframe=` → `status` / `tick` / `bar`
- `WS /ws/state?client=` → 畫圖／設定即時同步（`state` / `delete` / `hello` / `pong`）

## 從其他裝置連線（手機 / iPad）

- 同一個 WiFi：server 改用 `--host 0.0.0.0` 啟動，然後開 `http://<這台電腦的 IP>:8000/`
- 從外面連：`tailscale serve --bg 8000`，用自己的 Tailscale HTTPS 網址開啟（詳見 [SETUP.md](SETUP.md)）

> server 沒有認證，請務必走 Tailscale 這類私有網路，不要直接把 port 轉發到公網。

## 授權與免責聲明

- 程式碼：[MIT](LICENSE)
- 行情資料：Shioaji（永豐金證券）、FinMind、Binance 公開行情。**請勿散布或再販售取得的行情資料**，資料僅供個人研究使用
- 本專案僅供技術學習與個人看盤，**不構成任何投資建議**，使用風險自負
- 前端圖表元件：[TradeCanvas](https://tradecanvas.dev/)（MIT）
