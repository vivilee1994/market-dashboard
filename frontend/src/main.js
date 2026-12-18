import { LIGHT_THEME } from '@tradecanvas/chart'
import { ChartWidget } from '@tradecanvas/chart/widget'
import { registerWidgetLocales } from '@tradecanvas/chart/widget/locales'
import { MarketFeed } from './feed.js'
import {
  StateSync,
  attachStateSync,
  makeServerLayouts,
  migrateLocalLayouts,
  primeMirrorKeys,
  watchLocalKeys,
} from './sync.js'

// 註冊內建語系（含繁體中文 'zh-Hant'）
registerWidgetLocales()

const feed = new MarketFeed()
const sync = new StateSync()

// 先取伺服器快照，把別台存過的外觀/收藏寫回 localStorage，再建 widget（建構時才讀得到）
await sync.ready()
primeMirrorKeys(sync)
migrateLocalLayouts(sync)

// 預設外觀：白色背景、無格線
const WHITE_LIGHT_THEME = { ...LIGHT_THEME, background: '#ffffff' }

const DEFAULT_SYMBOLS = [
  { symbol: 'TXFR1', description: '臺股期貨 近月（連續）', exchange: 'TAIFEX', type: 'futures' },
  { symbol: 'MXFR1', description: '小型臺指期貨 近月（連續）', exchange: 'TAIFEX', type: 'futures' },
  { symbol: 'TMFR1', description: '微型臺指期貨 近月（連續）', exchange: 'TAIFEX', type: 'futures' },
]

const TIMEFRAMES = ['1m', '3m', '5m', '15m', '30m', '1h', '4h', '1d', '1w', '1M']

// 可用 ?symbol=BTCUSDT&timeframe=4h 直接開指定商品
const params = new URLSearchParams(location.search)
const initialSymbol = (params.get('symbol') || 'TXFR1').toUpperCase()
const tfParam = params.get('timeframe') || '1m'
const initialTimeframe = TIMEFRAMES.includes(tfParam) ? tfParam : '1m'

let stateSync = null

const widget = new ChartWidget(document.getElementById('chart'), {
  symbol: initialSymbol,
  timeframe: initialTimeframe,
  locale: 'zh-Hant',
  theme: WHITE_LIGHT_THEME,
  feed,
  symbols: DEFAULT_SYMBOLS,
  timeframes: TIMEFRAMES,
  // 具名版面存到伺服器（跨裝置共用；舊的 localStorage 版面在 migrateLocalLayouts 上傳）
  layouts: { storage: makeServerLayouts(sync), autoSave: true },
  // 切換商品時同步網址與標題（重新整理仍停在同商品）
  onSymbolChange: (symbol) => {
    document.title = `看盤 — ${symbol}`
    const url = new URL(location.href)
    url.searchParams.set('symbol', symbol)
    history.replaceState(null, '', url)
    stateSync?.onSymbolChange(symbol)
  },
  chartOptions: {
    timeZone: 'Asia/Taipei',
    numberLocale: 'zh-TW',
    grid: { visible: false },
    overrides: {
      'background.color': '#ffffff',
      'grid.horizontal.visible': false,
      'grid.vertical.visible': false,
    },
  },
})

// 跨裝置同步：每檔商品的畫圖/指標/警示 + 全域 Chart Settings 外觀 + 具名版面
stateSync = attachStateSync(widget, sync)
watchLocalKeys(sync)

// 方便在瀏覽器 console 檢查
window.widget = widget
window.marketSync = sync
