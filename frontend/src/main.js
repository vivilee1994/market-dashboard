import { LIGHT_THEME } from '@tradecanvas/chart'
import { ChartWidget } from '@tradecanvas/chart/widget'
import { registerWidgetLocales } from '@tradecanvas/chart/widget/locales'
import { MarketFeed } from './feed.js'

// 註冊內建語系（含繁體中文 'zh-Hant'）
registerWidgetLocales()

const feed = new MarketFeed()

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

const widget = new ChartWidget(document.getElementById('chart'), {
  symbol: initialSymbol,
  timeframe: initialTimeframe,
  locale: 'zh-Hant',
  theme: WHITE_LIGHT_THEME,
  feed,
  symbols: DEFAULT_SYMBOLS,
  timeframes: TIMEFRAMES,
  // 切換商品時同步網址與標題（重新整理仍停在同商品）
  onSymbolChange: (symbol) => {
    document.title = `看盤 — ${symbol}`
    const url = new URL(location.href)
    url.searchParams.set('symbol', symbol)
    history.replaceState(null, '', url)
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

// 方便在瀏覽器 console 檢查
window.widget = widget
