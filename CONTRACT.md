# 不可變介面
- 本地服務：https://your-machine.your-tailnet.ts.net/（
- GET /bars?symbol=&timeframe= → {"bars":[...]}
- GET /search?q= → [{"symbol","description","type","exchange"}]
- GET /api/state → {"docs":{key:{"value","rev","updatedAt","by"}},"serverTime"}
- PUT /api/state/{key} body {"value":...} → 寫入（整份覆蓋）並推播其他裝置
- DELETE /api/state/{key} → 刪除文件並推播
- WS /ws/state?client= → 同步畫圖/設定（送出 put/delete；收到 state/delete/hello/pong）
- 永豐 Shioaji 只在 server/shioaji_client.py 裡出現
- 前端不 import shioaji