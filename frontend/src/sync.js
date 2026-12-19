/**
 * 跨裝置狀態同步（畫圖 / 指標 / 警示 / Chart Settings 外觀）。
 *
 * 伺服器文件（key -> {value, rev, updatedAt, by}），整份最後寫入者贏：
 * - symbol:<SYMBOL> 每檔商品的畫布狀態（= widget.captureLayout() 去掉 symbol/timeframe/theme/settings）
 * - settings        全域 Chart Settings（= widget.getSettings()）
 * - drawingStyle    全域繪圖樣式（= chart.getDrawingStyle()，新畫圖的預設顏色/線寬/線型）
 * - layout:<id>     具名版面（SavedLayout）
 * - kv:<localStorage key>  其他外觀/收藏/模板/watchlist（下次載入生效）
 *
 * 傳輸：GET /api/state（初始快照）、WS /ws/state（即時推播；斷線時 HTTP PUT 保底）。
 */

const SYMBOL_PREFIX = 'symbol:'
const SETTINGS_KEY = 'settings'
const DRAWING_STYLE_KEY = 'drawingStyle'
const LAYOUT_PREFIX = 'layout:'
const KV_PREFIX = 'kv:'
const CACHE_PREFIX = 'mkd:state:'

const PUT_DEBOUNCE_MS = 400
const LOCAL_CAPTURE_MS = 300
const REMOTE_SUPPRESS_MS = 2000
const READY_FALLBACK_MS = 4000
const WS_RETRY_MIN_MS = 1000
const WS_RETRY_MAX_MS = 15000
const SNAPSHOT_TIMEOUT_MS = 2500
const MIRROR_POLL_MS = 1000
const STYLE_POLL_MS = 1000
const PING_MS = 25000

/** 由 widget 寫進 localStorage、需要跨裝置鏡像的外觀/收藏/模板（下次載入生效）。 */
export const MIRRORED_LOCAL_KEYS = [
  'tcw:drawing-defaults',
  'tcw:draw-templates',
  'tcw:draw-favorites',
  'tcw:indicator-templates',
  'tcw:indicator-defaults',
  'tcw:indicator-favorites',
  'tcw:watchlists',
  'tcw:dockWidth',
  'tcw:tf-favorites',
  'tcw:tf-custom',
  'tcw:recentCommands',
  'tcw:favoritesBar',
  'tcw:chart-templates',
  'tcw:tape',
]

/** 沒有任何文件的商品要套用的「空畫布」（清掉前一檔商品的畫圖/指標/警示）。 */
const EMPTY_CHART = {
  version: 3,
  chartType: 'candlestick',
  indicators: [],
  drawings: [],
  orders: [],
  positions: [],
  alerts: [],
}

function randomId() {
  return globalThis.crypto?.randomUUID?.() ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`
}

function sameJson(a, b) {
  return JSON.stringify(a) === JSON.stringify(b)
}

function encodePath(key) {
  return encodeURIComponent(key)
}

async function fetchWithTimeout(url, ms) {
  const controller = typeof AbortController !== 'undefined' ? new AbortController() : null
  const timer = controller ? setTimeout(() => controller.abort(), ms) : null
  try {
    return await fetch(url, controller ? { signal: controller.signal } : undefined)
  } finally {
    if (timer) clearTimeout(timer)
  }
}

function readLocal(key) {
  try {
    return localStorage.getItem(key)
  } catch {
    return null
  }
}

function writeLocal(key, value) {
  try {
    localStorage.setItem(key, value)
    return true
  } catch {
    return false
  }
}

export class StateSync {
  constructor({ clientId } = {}) {
    this.clientId = clientId || randomId()
    this.docs = new Map() // key -> { value, rev, updatedAt, by }
    this.pending = new Map() // key -> { timer, value }
    this.suppress = new Map() // key -> timestamp（遠端套用後的冷卻，避免回音）
    this.listeners = new Map() // key -> Set<fn>
    this.statusListeners = new Set()
    this.ws = null
    this.status = 'idle'
    this.retryMs = WS_RETRY_MIN_MS
    this.retryTimer = null
    this.pingTimer = null
    this._flush = () => this.flush()
    if (typeof window !== 'undefined') {
      window.addEventListener('pagehide', this._flush)
      window.addEventListener('online', () => {
        this.retryMs = WS_RETRY_MIN_MS
        if (!this.ws) {
          if (this.retryTimer) {
            clearTimeout(this.retryTimer)
            this.retryTimer = null
          }
          this.connect()
        }
      })
    }
  }

  // --- 對外 ---------------------------------------------------------------

  /** 先取伺服器快照（失敗不擋啟動），再連 WS。 */
  async ready() {
    try {
      const res = await fetchWithTimeout('/api/state', SNAPSHOT_TIMEOUT_MS)
      if (res.ok) {
        const data = await res.json()
        for (const [key, doc] of Object.entries(data.docs || {})) {
          const cur = this.docs.get(key)
          if (!cur || (doc.rev ?? 0) >= (cur.rev ?? 0)) this.docs.set(key, doc)
        }
      }
    } catch {
      /* 離線：先用本機快取，WS 連上後再收推播 */
    }
    this.connect()
    return this
  }

  connect() {
    if (this.ws || typeof WebSocket === 'undefined') return
    const proto = location.protocol === 'https:' ? 'wss' : 'ws'
    const url = `${proto}://${location.host}/ws/state?client=${encodeURIComponent(this.clientId)}`
    let ws
    try {
      ws = new WebSocket(url)
    } catch {
      this._scheduleRetry()
      return
    }
    this.ws = ws
    ws.onopen = () => {
      this.retryMs = WS_RETRY_MIN_MS
      this._setStatus('connected')
      this._startPing()
      this.flush() // 離線期間排隊的變更
    }
    ws.onmessage = (event) => this._onMessage(event.data)
    ws.onclose = () => {
      if (this.ws !== ws) return
      this.ws = null
      this._stopPing()
      this._setStatus('disconnected')
      this._scheduleRetry()
    }
    ws.onerror = () => {
      /* onclose 會接手重連 */
    }
  }

  get(key) {
    return this.docs.get(key) ?? null
  }

  keys() {
    return [...this.docs.keys()]
  }

  /** 本機狀態有變 → 上傳（debounce；值與伺服器相同就不送）。 */
  put(key, value, { immediate = false } = {}) {
    const cur = this.docs.get(key)
    if (cur && sameJson(cur.value, value)) return
    if ((this.suppress.get(key) || 0) > Date.now()) return
    const prev = this.pending.get(key)
    if (prev) clearTimeout(prev.timer)
    this.pending.delete(key)
    if (immediate) {
      this._send(key, value)
      return
    }
    const timer = setTimeout(() => {
      if (this.pending.get(key)?.timer !== timer) return
      this.pending.delete(key)
      this._send(key, value)
    }, PUT_DEBOUNCE_MS)
    this.pending.set(key, { timer, value })
  }

  remove(key) {
    const prev = this.pending.get(key)
    if (prev) {
      clearTimeout(prev.timer)
      this.pending.delete(key)
    }
    if (this._sendWs({ type: 'delete', key })) return
    fetch(`/api/state/${encodePath(key)}?by=${encodeURIComponent(this.clientId)}`, {
      method: 'DELETE',
      keepalive: true,
    }).catch(() => {})
  }

  /** 立刻送出所有排隊中的變更（切換商品、關頁前）。 */
  flush() {
    for (const [key, entry] of [...this.pending]) {
      clearTimeout(entry.timer)
      this.pending.delete(key)
      this._send(key, entry.value)
    }
  }

  /** 聽某個 key 的遠端變更（自己送出的回音不會觸發）。回傳取消函式。 */
  onRemote(key, callback) {
    let set = this.listeners.get(key)
    if (!set) {
      set = new Set()
      this.listeners.set(key, set)
    }
    set.add(callback)
    return () => set.delete(callback)
  }

  onStatus(callback) {
    this.statusListeners.add(callback)
    return () => this.statusListeners.delete(callback)
  }

  // --- 內部 ---------------------------------------------------------------

  _setStatus(status) {
    if (this.status === status) return
    this.status = status
    for (const fn of [...this.statusListeners]) {
      try {
        fn(status)
      } catch {
        /* 忽略 listener 錯誤 */
      }
    }
  }

  _scheduleRetry() {
    if (this.retryTimer) return
    const delay = this.retryMs
    this.retryMs = Math.min(this.retryMs * 2, WS_RETRY_MAX_MS)
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null
      this.connect()
    }, delay)
  }

  _startPing() {
    this._stopPing()
    this.pingTimer = setInterval(() => this._sendWs({ type: 'ping' }), PING_MS)
  }

  _stopPing() {
    if (this.pingTimer) {
      clearInterval(this.pingTimer)
      this.pingTimer = null
    }
  }

  _sendWs(message) {
    const ws = this.ws
    if (!ws || ws.readyState !== 1) return false
    try {
      ws.send(JSON.stringify(message))
      return true
    } catch {
      return false
    }
  }

  _send(key, value) {
    if (this._sendWs({ type: 'put', key, value })) return
    fetch(`/api/state/${encodePath(key)}`, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ value, by: this.clientId }),
      keepalive: true,
    })
      .then((res) => {
        if (!res.ok) throw new Error(`state put failed: ${res.status}`)
      })
      .catch(() => this._requeue(key, value))
  }

  _requeue(key, value) {
    if (this.pending.has(key)) return
    const timer = setTimeout(() => {
      if (this.pending.get(key)?.timer !== timer) return
      this.pending.delete(key)
      this._send(key, value)
    }, this.retryMs)
    this.pending.set(key, { timer, value })
  }

  _onMessage(raw) {
    let msg
    try {
      msg = JSON.parse(raw)
    } catch {
      return
    }
    if (!msg || typeof msg !== 'object') return
    if (msg.type === 'state' && typeof msg.key === 'string') {
      const doc = { value: msg.value, rev: msg.rev ?? 0, updatedAt: msg.updatedAt ?? 0, by: msg.origin || '' }
      const cur = this.docs.get(msg.key)
      if (cur && (cur.rev ?? 0) > doc.rev) return
      this.docs.set(msg.key, doc)
      if (msg.origin === this.clientId) return // 自己的回音：只更新 docs
      this.suppress.set(msg.key, Date.now() + REMOTE_SUPPRESS_MS)
      this._notify(msg.key, {
        key: msg.key,
        value: doc.value,
        rev: doc.rev,
        updatedAt: doc.updatedAt,
        by: doc.by,
      })
      return
    }
    if (msg.type === 'delete' && typeof msg.key === 'string') {
      this.docs.delete(msg.key)
      if (msg.origin === this.clientId) return
      this._notify(msg.key, { key: msg.key, deleted: true })
    }
  }

  _notify(key, change) {
    const set = this.listeners.get(key)
    if (!set) return
    for (const fn of [...set]) {
      try {
        fn(change)
      } catch (err) {
        console.error('[sync] listener error', err)
      }
    }
  }
}

// --- 其他 localStorage 外觀 key 的鏡像 ---------------------------------------

/** 建 widget 之前呼叫：把伺服器上的外觀 key 寫回 localStorage（widget 建構時才讀得到）。 */
export function primeMirrorKeys(sync) {
  for (const key of MIRRORED_LOCAL_KEYS) {
    const doc = sync.get(KV_PREFIX + key)
    if (doc && typeof doc.value === 'string') {
      if (doc.value !== readLocal(key)) writeLocal(key, doc.value)
    } else {
      const local = readLocal(key)
      if (local != null) sync.put(KV_PREFIX + key, local)
    }
  }
}

/** 監看這些 localStorage key：本機有變就推伺服器；遠端有變就寫回 localStorage（下次載入生效）。 */
export function watchLocalKeys(sync) {
  const last = new Map()
  for (const key of MIRRORED_LOCAL_KEYS) last.set(key, readLocal(key))

  const timer = setInterval(() => {
    for (const key of MIRRORED_LOCAL_KEYS) {
      const cur = readLocal(key)
      if (cur === last.get(key)) continue
      last.set(key, cur)
      if (cur == null) sync.remove(KV_PREFIX + key)
      else sync.put(KV_PREFIX + key, cur)
    }
  }, MIRROR_POLL_MS)

  for (const key of MIRRORED_LOCAL_KEYS) {
    sync.onRemote(KV_PREFIX + key, (change) => {
      if (change.deleted) {
        try {
          localStorage.removeItem(key)
        } catch {
          /* ignore */
        }
        last.set(key, null)
        return
      }
      if (typeof change.value !== 'string') return
      if (writeLocal(key, change.value)) last.set(key, change.value)
    })
  }

  return () => clearInterval(timer)
}

// --- 具名版面（LayoutStorage）搬到伺服器 -------------------------------------

function layoutSummary(doc) {
  const value = doc && doc.value
  if (!value || typeof value !== 'object' || typeof value.id !== 'string' || typeof value.name !== 'string') return null
  return {
    id: value.id,
    name: value.name,
    ...(typeof value.symbol === 'string' ? { symbol: value.symbol } : {}),
    ...(typeof value.timeframe === 'string' ? { timeframe: value.timeframe } : {}),
    updatedAt: Number(doc.updatedAt) || Number(value.updatedAt) || 0,
    ...(typeof value.kind === 'string' ? { kind: value.kind } : {}),
  }
}

export function makeServerLayouts(sync) {
  return {
    list() {
      return [...sync.docs.entries()]
        .filter(([key]) => key.startsWith(LAYOUT_PREFIX))
        .map(([, doc]) => layoutSummary(doc))
        .filter(Boolean)
        .sort((a, b) => b.updatedAt - a.updatedAt)
    },
    load(id) {
      const doc = sync.get(LAYOUT_PREFIX + id)
      const summary = layoutSummary(doc)
      if (!summary) return null
      return typeof doc.value.content === 'string' ? { ...summary, content: doc.value.content } : null
    },
    save(layout) {
      if (!layout || typeof layout.id !== 'string') return
      sync.put(
        LAYOUT_PREFIX + layout.id,
        {
          id: layout.id,
          name: layout.name,
          ...(typeof layout.symbol === 'string' ? { symbol: layout.symbol } : {}),
          ...(typeof layout.timeframe === 'string' ? { timeframe: layout.timeframe } : {}),
          ...(typeof layout.kind === 'string' ? { kind: layout.kind } : {}),
          content: layout.content,
        },
        { immediate: true },
      )
    },
    remove(id) {
      sync.remove(LAYOUT_PREFIX + id)
    },
  }
}

/** 第一次啟動：把之前存在這台瀏覽器（tcw:layouts:*）的具名版面上傳到伺服器。 */
export function migrateLocalLayouts(sync) {
  try {
    if (sync.keys().some((key) => key.startsWith(LAYOUT_PREFIX))) return
    const index = JSON.parse(readLocal('tcw:layouts:index') || '[]')
    if (!Array.isArray(index)) return
    for (const entry of index) {
      if (!entry || typeof entry.id !== 'string') continue
      const content = readLocal(`tcw:layouts:item:${entry.id}`)
      if (typeof content !== 'string') continue
      sync.put(
        LAYOUT_PREFIX + entry.id,
        {
          id: entry.id,
          name: typeof entry.name === 'string' && entry.name ? entry.name : 'Layout',
          ...(typeof entry.symbol === 'string' ? { symbol: entry.symbol } : {}),
          ...(typeof entry.timeframe === 'string' ? { timeframe: entry.timeframe } : {}),
          ...(typeof entry.kind === 'string' ? { kind: entry.kind } : {}),
          content,
        },
        { immediate: true },
      )
    }
  } catch {
    /* 舊資料壞掉就算了 */
  }
}

// --- 接上 ChartWidget ---------------------------------------------------------

/**
 * 把 widget 接到同步層：
 * - 每檔商品的畫圖/指標/警示/尺度（chart.on('stateChange') → debounce → symbol:<SYM>）
 * - 全域 Chart Settings 外觀（widget.onSettingsChange → settings）
 * - 商品資料載入後（dataUpdate）套用該商品的伺服器版本；沒有文件就清成空畫布
 * 回傳 { onSymbolChange(symbol), flush() }；main.js 的 onSymbolChange 要呼叫 onSymbolChange。
 */
export function attachStateSync(widget, sync) {
  const chart = widget.getChart()
  const state = { symbol: String(widget.getSymbol() || '').toUpperCase(), ready: false, applying: false, pushTimer: null }
  let applyingSettings = false
  let watchOff = null
  let readyTimer = null

  const symbolKey = (symbol) => SYMBOL_PREFIX + symbol

  function readCache(key) {
    const raw = readLocal(CACHE_PREFIX + key)
    if (!raw) return null
    try {
      const parsed = JSON.parse(raw)
      if (!parsed || typeof parsed !== 'object' || !parsed.value) return null
      return parsed
    } catch {
      return null
    }
  }

  function writeCache(key, value, stamp) {
    writeLocal(CACHE_PREFIX + key, JSON.stringify({ t: stamp ?? Date.now(), value }))
  }

  // --- 每檔商品的畫布狀態 -------------------------------------------------

  function captureSymbolDoc() {
    const layout = widget.captureLayout()
    const chartState = { ...(layout.chart || {}) }
    delete chartState.symbol
    delete chartState.timeframe
    return { v: 1, scaleMode: layout.scaleMode, invertScale: layout.invertScale, chart: chartState }
  }

  /** 這份畫布文件有沒有內容（畫圖/指標/警示/非預設 K 線種類/樣式覆蓋）。 */
  function hasContent(value) {
    if (!value || typeof value !== 'object') return false
    const chartState = value.chart || {}
    const has = (list) => Array.isArray(list) && list.length > 0
    if (has(chartState.drawings) || has(chartState.indicators) || has(chartState.alerts)) return true
    if (has(chartState.orders) || has(chartState.positions)) return true
    if (chartState.chartType && chartState.chartType !== 'candlestick') return true
    if (chartState.chartTypeOptions && Object.keys(chartState.chartTypeOptions).length > 0) return true
    if (chartState.overrides && Object.keys(chartState.overrides).length > 0) return true
    return false
  }

  /** 空白狀態只有在「本來有東西要清掉」時才推（避免每逛一檔商品就建一份空文件）。 */
  function shouldPushBlank(symbol) {
    const server = sync.get(symbolKey(symbol))
    const local = readCache(`symbol:${symbol}`)
    return Boolean((server && hasContent(server.value)) || (local && hasContent(local.value)))
  }

  function applyDoc(symbol, value, stamp) {
    if (widget.getSymbol() !== symbol) return
    const settings = widget.getSettings()
    const content = value && typeof value === 'object' ? value : null
    const doc = {
      v: 1,
      symbol,
      timeframe: widget.getTimeframe(),
      scaleMode: content?.scaleMode ?? settings.scaleMode,
      invertScale: content ? content.invertScale === true : settings.invertScale === true,
      chart: content?.chart ?? EMPTY_CHART,
      settings: undefined,
    }
    state.applying = true
    let restore = null
    try {
      restore = widget.restoreLayout(doc)
    } catch (err) {
      console.warn('[sync] restoreLayout failed', err)
    }
    Promise.resolve(restore)
      .catch((err) => console.warn('[sync] restoreLayout failed', err))
      .finally(() => {
        state.applying = false
        if (content && widget.getSymbol() === symbol) writeCache(`symbol:${symbol}`, captureSymbolDoc(), stamp)
      })
  }

  function onLocalChange() {
    if (state.applying || !state.ready) return
    if (state.pushTimer) clearTimeout(state.pushTimer)
    const symbol = state.symbol
    state.pushTimer = setTimeout(() => {
      state.pushTimer = null
      if (state.applying || !state.ready || state.symbol !== symbol) return
      const value = captureSymbolDoc()
      if (!hasContent(value) && !shouldPushBlank(symbol)) return
      writeCache(`symbol:${symbol}`, value)
      sync.put(symbolKey(symbol), value)
    }, LOCAL_CAPTURE_MS)
  }

  /** 把目前畫面上的狀態立刻落地（切商品前、關頁前）。 */
  function flush() {
    if (state.pushTimer) {
      clearTimeout(state.pushTimer)
      state.pushTimer = null
    }
    if (state.applying || !state.ready) return
    const symbol = state.symbol
    const value = captureSymbolDoc()
    if (!hasContent(value) && !shouldPushBlank(symbol)) return
    writeCache(`symbol:${symbol}`, value)
    sync.put(symbolKey(symbol), value, { immediate: true })
  }

  /** 資料載入完成：挑「伺服器 / 本機快取」較新的那份套用；本機較新就順便推上去。 */
  function syncSymbolState() {
    const symbol = state.symbol
    if (widget.getSymbol() !== symbol) return
    const server = sync.get(symbolKey(symbol))
    const local = readCache(`symbol:${symbol}`)
    if (local && local.value && (!server || (local.t || 0) > (server.updatedAt || 0))) {
      applyDoc(symbol, local.value, local.t)
      if (!server || !sameJson(server.value, local.value)) {
        if (hasContent(local.value) || (server && hasContent(server.value))) sync.put(symbolKey(symbol), local.value)
      }
      return
    }
    if (server && server.value) {
      applyDoc(symbol, server.value, server.updatedAt)
      return
    }
    applyDoc(symbol, null, Date.now())
  }

  // --- 就緒 / 切換商品 ----------------------------------------------------

  function clearReadyTimer() {
    if (readyTimer) {
      clearTimeout(readyTimer)
      readyTimer = null
    }
  }

  function markReady() {
    if (state.ready) return
    state.ready = true
    clearReadyTimer()
    syncSymbolState()
  }

  function scheduleReadyFallback() {
    clearReadyTimer()
    readyTimer = setTimeout(() => {
      readyTimer = null
      if (state.ready || widget.getSymbol() !== state.symbol) return
      state.ready = true
      syncSymbolState()
    }, READY_FALLBACK_MS)
  }

  function watchSymbol(symbol) {
    if (watchOff) {
      try {
        watchOff()
      } catch {
        /* ignore */
      }
    }
    watchOff = sync.onRemote(symbolKey(symbol), (change) => {
      if (state.symbol !== symbol || !state.ready) return
      applyDoc(symbol, change.deleted ? null : change.value, change.updatedAt)
    })
  }

  function onSymbolChange(symbol) {
    flush() // 舊商品最後狀態先落地（此時 chart 還是舊商品的畫圖）
    clearReadyTimer()
    state.symbol = String(symbol || '').toUpperCase()
    state.ready = false
    watchSymbol(state.symbol)
    scheduleReadyFallback()
  }

  chart.on('stateChange', () => onLocalChange())
  chart.on('dataUpdate', (event) => {
    const payload = event && event.payload
    if (!payload || payload.kind !== 'bars' || !payload.length) return
    if (state.ready) return
    if (String(chart.getSymbol() || '').toUpperCase() !== state.symbol) return
    markReady()
  })

  // --- 全域 Chart Settings 外觀 --------------------------------------------

  function applySettingsValue(value, stamp) {
    if (!value || typeof value !== 'object') return
    applyingSettings = true
    try {
      widget.setSettings(value)
    } catch (err) {
      console.warn('[sync] setSettings failed', err)
    } finally {
      applyingSettings = false
    }
    writeCache(SETTINGS_KEY, value, stamp)
  }

  widget.onSettingsChange((settings) => {
    if (applyingSettings) return
    writeCache(SETTINGS_KEY, settings)
    sync.put(SETTINGS_KEY, settings)
  })

  sync.onRemote(SETTINGS_KEY, (change) => {
    if (change.deleted) return
    applySettingsValue(change.value, change.updatedAt)
  })

  const serverSettings = sync.get(SETTINGS_KEY)
  const localSettings = readCache(SETTINGS_KEY)
  if (
    localSettings &&
    localSettings.value &&
    (!serverSettings || (localSettings.t || 0) > (serverSettings.updatedAt || 0))
  ) {
    applySettingsValue(localSettings.value, localSettings.t)
    if (!serverSettings || !sameJson(serverSettings.value, localSettings.value)) {
      sync.put(SETTINGS_KEY, localSettings.value, { immediate: true })
    }
  } else if (serverSettings && serverSettings.value) {
    applySettingsValue(serverSettings.value, serverSettings.updatedAt)
  } else {
    sync.put(SETTINGS_KEY, widget.getSettings(), { immediate: true })
  }

  // --- 全域繪圖樣式（新畫圖的預設顏色/線寬/線型） ---------------------------

  let applyingStyle = false
  let lastStyle = null

  function readStyle() {
    try {
      return chart.getDrawingStyle?.() ?? null
    } catch {
      return null
    }
  }

  function applyDrawingStyle(value, stamp) {
    if (!value || typeof value !== 'object') return
    applyingStyle = true
    try {
      chart.setDrawingStyle(value)
    } catch (err) {
      console.warn('[sync] setDrawingStyle failed', err)
    } finally {
      applyingStyle = false
      lastStyle = readStyle()
    }
    writeCache(DRAWING_STYLE_KEY, value, stamp)
  }

  function captureStyle(immediate = false) {
    if (applyingStyle) return
    const style = readStyle()
    if (!style || sameJson(style, lastStyle)) return
    lastStyle = style
    writeCache(DRAWING_STYLE_KEY, style)
    sync.put(DRAWING_STYLE_KEY, style, { immediate })
  }

  // setDrawingStyle 只改記憶體（不發 stateChange），所以用輪詢比對
  if (typeof window !== 'undefined') setInterval(() => captureStyle(false), STYLE_POLL_MS)

  sync.onRemote(DRAWING_STYLE_KEY, (change) => {
    if (change.deleted) return
    applyDrawingStyle(change.value, change.updatedAt)
  })

  const serverStyle = sync.get(DRAWING_STYLE_KEY)
  const localStyle = readCache(DRAWING_STYLE_KEY)
  if (
    localStyle &&
    localStyle.value &&
    (!serverStyle || (localStyle.t || 0) > (serverStyle.updatedAt || 0))
  ) {
    applyDrawingStyle(localStyle.value, localStyle.t)
    if (!serverStyle || !sameJson(serverStyle.value, localStyle.value)) {
      sync.put(DRAWING_STYLE_KEY, localStyle.value, { immediate: true })
    }
  } else if (serverStyle && serverStyle.value) {
    applyDrawingStyle(serverStyle.value, serverStyle.updatedAt)
  } else {
    lastStyle = readStyle()
    if (lastStyle) sync.put(DRAWING_STYLE_KEY, lastStyle, { immediate: true })
  }

  // --- 啟動 ---------------------------------------------------------------

  watchSymbol(state.symbol)
  scheduleReadyFallback()

  if (typeof window !== 'undefined') {
    window.addEventListener('pagehide', () => {
      captureStyle(true)
      flush()
    })
    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'hidden') {
        captureStyle(true)
        flush()
      }
    })
  }

  return { onSymbolChange, flush }
}
