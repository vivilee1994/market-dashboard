/**
 * 手機版「輸入週期」欄位的保護。
 *
 * widget 的下拉面板（tcw-dropdown）在 open() 時會掛
 *   window.addEventListener('resize', onAway)
 *   document.addEventListener('scroll', onScroll, { capture: true, passive: true })
 * 只要版面尺寸變動 / 頁面捲動就把面板關掉（display:none）。
 * 手機點週期輸入框（.tcw-tf-custom-input，字級只有 12px）時，iOS 會自動放大頁面、
 * Android 會因鍵盤改變可視高度，兩者都會觸發 resize/scroll → 面板立刻關閉、
 * 文字框和鍵盤跟著消失。
 *
 * 這裡只做一件事：當焦點在那個輸入框內時，讓 window 的 resize 與 document 的
 * scroll listener 暫時不執行；離開輸入框後延遲補發一次 resize，讓被略過的版面
 * 調整補上。必須在 new ChartWidget() 之前呼叫（widget 才拿得到包裝後的
 * addEventListener）。
 */

const INPUT_SELECTOR = '.tcw-tf-custom-input'
const WRAP_DELAY_MS = 300

export function guardMobileTimeframeInput() {
  if (typeof window === 'undefined' || typeof document === 'undefined') return
  if (window.__mkdTfInputGuard) return
  window.__mkdTfInputGuard = true

  const isEditing = () => {
    const el = document.activeElement
    return Boolean(el && typeof el.matches === 'function' && el.matches(INPUT_SELECTOR))
  }

  // 原始 listener -> wrapper（removeEventListener 要用同一個 wrapper 才拆得掉）
  const wrappers = new Map()

  const wrapListener = (listener) => {
    if (!listener) return null
    const cached = wrappers.get(listener)
    if (cached) return cached
    let wrapper = null
    if (typeof listener === 'function') {
      wrapper = function guarded(event) {
        if (isEditing()) return
        return listener.call(this, event)
      }
    } else if (typeof listener === 'object' && typeof listener.handleEvent === 'function') {
      wrapper = {
        handleEvent(event) {
          if (isEditing()) return
          return listener.handleEvent(event)
        },
      }
    }
    if (wrapper) wrappers.set(listener, wrapper)
    return wrapper
  }

  const TARGETS = [
    [window, 'resize'],
    [document, 'scroll'],
  ]

  for (const [target, type] of TARGETS) {
    const add = target.addEventListener.bind(target)
    const remove = target.removeEventListener.bind(target)

    target.addEventListener = function (t, listener, options) {
      if (t !== type) return add(t, listener, options)
      const wrapper = wrapListener(listener)
      return add(t, wrapper ?? listener, options)
    }

    target.removeEventListener = function (t, listener, options) {
      if (t !== type) return remove(t, listener, options)
      return remove(t, wrappers.get(listener) ?? listener, options)
    }
  }

  // 離開輸入框：延遲補發一次 resize（等點擊事件先跑完，避免把剛點的下拉面板關掉）
  document.addEventListener(
    'focusout',
    (event) => {
      const el = event.target
      if (!el || typeof el.matches !== 'function' || !el.matches(INPUT_SELECTOR)) return
      setTimeout(() => {
        if (isEditing()) return
        try {
          window.dispatchEvent(new Event('resize'))
        } catch {
          /* ignore */
        }
      }, WRAP_DELAY_MS)
    },
    true,
  )
}
