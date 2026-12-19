import { LIGHT_THEME } from '@tradecanvas/chart'
import { ChartWidget } from '@tradecanvas/chart/widget'
import { MarketFeed } from './feed.js'
import { guardMobileTimeframeInput } from './mobileTfInput.js'
import { applyDrawingToolColors } from './toolDefaultColors.js'
import {
  StateSync,
  attachStateSync,
  makeServerLayouts,
  migrateLocalLayouts,
  primeMirrorKeys,
  watchLocalKeys,
} from './sync.js'

// UI language: English. 'en' is the widget's built-in default table, so
// registerWidgetLocales() (the 30 extra language tables) is not needed.

const feed = new MarketFeed()
const sync = new StateSync()

// Fetch the server snapshot first and mirror appearance/favorites saved on other
// devices back into localStorage before the widget is built (it reads them on construction)
await sync.ready()
primeMirrorKeys(sync)
migrateLocalLayouts(sync)

// Default look: white background, no grid lines
const WHITE_LIGHT_THEME = { ...LIGHT_THEME, background: '#ffffff' }

const DEFAULT_SYMBOLS = [
  { symbol: 'TXFR1', description: 'TAIEX Index Futures - Front Month (Continuous)', exchange: 'TAIFEX', type: 'futures' },
  { symbol: 'MXFR1', description: 'Mini TAIEX Index Futures - Front Month (Continuous)', exchange: 'TAIFEX', type: 'futures' },
  { symbol: 'TMFR1', description: 'Micro TAIEX Index Futures - Front Month (Continuous)', exchange: 'TAIFEX', type: 'futures' },
]

const TIMEFRAMES = ['1m', '3m', '5m', '15m', '30m', '1h', '4h', '1d', '1w', '1M']

// Open a specific symbol directly with ?symbol=BTCUSDT&timeframe=4h
const params = new URLSearchParams(location.search)
const initialSymbol = (params.get('symbol') || 'TXFR1').toUpperCase()
const tfParam = params.get('timeframe') || '1m'
const initialTimeframe = TIMEFRAMES.includes(tfParam) ? tfParam : '1m'

let stateSync = null

// Mobile timeframe input: keep the iOS/Android keyboard resize/scroll from closing the dropdown
guardMobileTimeframeInput()

const widget = new ChartWidget(document.getElementById('chart'), {
  symbol: initialSymbol,
  timeframe: initialTimeframe,
  locale: 'en',
  theme: WHITE_LIGHT_THEME,
  feed,
  symbols: DEFAULT_SYMBOLS,
  timeframes: TIMEFRAMES,
  // Named layouts live on the server (shared across devices; old localStorage
  // layouts are uploaded by migrateLocalLayouts)
  layouts: { storage: makeServerLayouts(sync), autoSave: true },
  // Keep the URL and the title in sync when the symbol changes (reload stays on the same symbol)
  onSymbolChange: (symbol) => {
    document.title = `TradingView — ${symbol}`
    const url = new URL(location.href)
    url.searchParams.set('symbol', symbol)
    history.replaceState(null, '', url)
    stateSync?.onSymbolChange(symbol)
  },
  chartOptions: {
    timeZone: 'Asia/Taipei',
    numberLocale: 'en-US',
    grid: { visible: false },
    overrides: {
      'background.color': '#ffffff',
      'grid.horizontal.visible': false,
      'grid.vertical.visible': false,
    },
  },
})

// Per-tool default drawing colors (grey): wrap chart.get/setDrawingStyle first so
// attachStateSync goes through the wrapper
applyDrawingToolColors(widget.getChart())

// Cross-device sync: drawings/indicators/alerts per symbol + global Chart Settings + named layouts
stateSync = attachStateSync(widget, sync)
watchLocalKeys(sync)

// Handy for inspecting in the browser console
window.widget = widget
window.marketSync = sync
