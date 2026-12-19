# 安裝與設定（SETUP）

適用 **macOS** 與 **Linux**。Windows 不支援（`shioaji` 套件沒有 Windows 版）。

## 1. 前置需求

- Python 3.12（macOS：`brew install python@3.12`；Linux 用發行版套件或 pyenv）
- Node.js 20+（**只有**缺 `frontend/dist` 時才需要；`setup.sh` 會自動執行 `npm install && npm run build`）
- 永豐金證券 Shioaji API Key / Secret（申請方式見 [README](README.md#取得-shioaji-api-key)）

## 2. 取得程式碼

```bash
git clone https://github.com/<你的帳號>/market-dashboard.git
cd market-dashboard
```

## 3. 建立 `.env`

```bash
cp .env.example .env
```

編輯 `.env`，填入自己的 key：

```bash
SHIOAJI_API_KEY=your_api_key
SHIOAJI_SECRET_KEY=your_secret_key
FINMIND_TOKEN=          # 選填
```

`.env` 已在 `.gitignore` 內，不會被 commit。

## 4. 一鍵設定

```bash
./scripts/setup.sh
```

`setup.sh` 會：

1. 建立 `.venv` 並安裝 `requirements.txt`
2. 若 `frontend/dist` 不存在 → `npm install && npm run build`
3. 檢查 `.env` 是否存在
4. 產生 macOS 桌面啟動器 `~/Desktop/TradingView.command`

### 手動安裝（不想跑 `setup.sh`）

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -U pip
.venv/bin/pip install -r requirements.txt
(cd frontend && npm install && npm run build)
```

## 5. 啟動與停止

只給本機用（最安全，建議預設這樣）：

```bash
.venv/bin/python -m uvicorn server.main:app --host 127.0.0.1 --port 8000
```

要讓同 WiFi 的其他裝置連（**無認證**，只在可信任網路用）：

```bash
.venv/bin/python -m uvicorn server.main:app --host 0.0.0.0 --port 8000
```

啟動後打開 http://127.0.0.1:8000/

停止：

```bash
pkill -f "uvicorn server.main:app"
```

- 日誌：`data/server.log`（用桌面啟動器或 LaunchAgent 時）
- macOS 桌面啟動器：雙擊 `~/Desktop/TradingView.command`（server 沒跑會自動在背景下啟動，再開瀏覽器；可關掉 Terminal，server 繼續跑）
- 重新產生啟動器：`./scripts/make-launcher.sh`（port 可用環境變數 `TV_PORT` 改，預設 8000）

## 6. （選用）開機自動啟動（macOS LaunchAgent）

```bash
./scripts/install-autostart.sh
```

會安裝 `~/Library/LaunchAgents/com.marketdashboard.server.plist`，開機登入後自動在 `0.0.0.0:8000` 啟動（不開瀏覽器）。

移除：

```bash
launchctl bootout "gui/$(id -u)/com.marketdashboard.server"
rm ~/Library/LaunchAgents/com.marketdashboard.server.plist
```

## 7. 從其他裝置連線（手機 / iPad）

- 同一個 WiFi：`http://<這台電腦的 IP>:8000/`（server 需用 `--host 0.0.0.0` 啟動）
- 從外面連：`tailscale serve --bg 8000`，之後用 `https://<你的機器>.<你的 tailnet>.ts.net/` 開啟

> ⚠️ server 沒有認證：`/api/state` 任何連得到的人都能讀寫你的畫圖與設定。請只走 Tailscale 這類私有網路，**不要**把 port 直接轉發到公網。

## URL 參數

- `http://127.0.0.1:8000/?symbol=TXFR1&timeframe=1m` — 直接開指定商品與時間框架
- 商品：`TXFR1`（台指期近月連續）、`MXFR1`（小台）、`TMFR1`（微台）、永豐的台股與股票期貨（例如 `2330`）、Binance USDT 交易對（例如 `BTCUSDT`）

## 注意事項

- 改完前端要重建：`cd frontend && npm run build`（FastAPI 直接服務 `frontend/dist`，不用重啟 server）
- 同一組 Shioaji API Key 不要同時在兩台機器登入，可能互相踢掉；有兩台就申請兩組 key
- Shioaji 的中文商品名稱來自券商，搜尋結果會是中文；圖表介面是英文
- `data/` 全部不會進 git（見 `.gitignore`）：`bars.db` 是 K 線快取，`app_state.json` 是畫圖／設定同步資料；刪掉會自動重建
