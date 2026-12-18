import { defineConfig } from 'vite'

// 開發時 `npm run dev`（vite）會把 /ws 轉給本機 FastAPI（uvicorn :8000）。
// 正式使用時直接 `npm run build`，由 FastAPI 掛載 frontend/dist。
export default defineConfig({
  server: {
    proxy: {
      '/ws': { target: 'ws://127.0.0.1:8000', ws: true },
      '/bars': { target: 'http://127.0.0.1:8000' },
      '/search': { target: 'http://127.0.0.1:8000' },
      '/symbol': { target: 'http://127.0.0.1:8000' },
      '/api': { target: 'http://127.0.0.1:8000' },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
  },
})
