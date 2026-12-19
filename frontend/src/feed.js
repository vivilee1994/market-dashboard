/**
 * Multi-symbol DataFeed:
 * - History bars: backend /bars (SQLite cache + server-side multi-timeframe aggregation), pagesBack supported
 * - Live bars: /ws/market?symbol=&timeframe= pushes {type:'bar', bar, closed}
 * - Symbol info: /symbol, /search
 */

const TIMEFRAMES = [
  '1m', '3m', '5m', '10m', '15m', '30m', '45m',
  '1h', '2h', '3h', '4h', '6h', '8h', '12h',
  '1d', '2d', '3d', '1w', '1M',
]

function normalizeBar(bar) {
  return {
    time: Number(bar.time),
    open: Number(bar.open),
    high: Number(bar.high),
    low: Number(bar.low),
    close: Number(bar.close),
    volume: Number(bar.volume) || 0,
  }
}

export class MarketFeed {
  constructor(apiBase = '') {
    this.name = 'market'
    this.supportedTimeframes = TIMEFRAMES
    this.pagesBack = true
    this.apiBase = apiBase
  }

  _api(path) {
    return `${this.apiBase}${path}`
  }

  _wsUrl(symbol, timeframe) {
    const proto = location.protocol === 'https:' ? 'wss' : 'ws'
    const params = new URLSearchParams({ symbol, timeframe })
    return `${proto}://${location.host}/ws/market?${params}`
  }

  async resolveSymbol(symbol) {
    try {
      const res = await fetch(this._api(`/symbol?symbol=${encodeURIComponent(symbol)}`))
      if (!res.ok) return null
      const info = await res.json()
      return {
        symbol: info.symbol,
        description: info.description,
        exchange: info.exchange,
        type: info.type,
        pricePrecision: info.pricePrecision,
        minTick: info.minTick,
        timeZone: info.timeZone,
        sessions: info.sessions,
        currency: info.currency,
      }
    } catch {
      return null
    }
  }

  async searchSymbols(query, options = {}) {
    const limit = options.limit ?? 30
    try {
      const res = await fetch(
        this._api(`/search?q=${encodeURIComponent(query || '')}&limit=${limit}`),
        { signal: options.signal },
      )
      if (!res.ok) return []
      const rows = await res.json()
      return rows.map((row) => ({
        symbol: row.symbol,
        description: row.description,
        type: row.type,
        exchange: row.exchange,
      }))
    } catch {
      return []
    }
  }

  async getBars(request) {
    const { symbol, timeframe, countBack, before, signal } = request
    const params = new URLSearchParams({
      symbol,
      timeframe,
      countBack: String(countBack ?? 500),
    })
    if (before != null) params.set('before', String(before))
    try {
      const res = await fetch(this._api(`/bars?${params}`), { signal })
      if (!res.ok) return []
      const data = await res.json()
      return (data.bars || []).map(normalizeBar)
    } catch (err) {
      if (err && err.name === 'AbortError') throw err
      return []
    }
  }

  subscribeBars({ symbol, timeframe }, on) {
    const ws = new WebSocket(this._wsUrl(symbol, timeframe))
    ws.onopen = () => on.connection('connected')
    ws.onmessage = (event) => {
      let msg
      try {
        msg = JSON.parse(event.data)
      } catch {
        return
      }
      if (msg.type === 'status') {
        if (msg.status === 'error') on.error(msg.message || 'Server error')
        return
      }
      if (msg.type === 'bar' && msg.symbol === symbol && msg.timeframe === timeframe) {
        on.bar(normalizeBar(msg.bar), Boolean(msg.closed))
      }
    }
    ws.onerror = () => on.error('WebSocket connection error')
    ws.onclose = () => on.connection('disconnected')
    return () => {
      ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
      ws.close()
    }
  }
}
