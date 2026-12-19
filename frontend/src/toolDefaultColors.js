/**
 * 指定畫圖工具的預設顏色。
 *
 * TradeCanvas 新畫圖的樣式（顏色/線寬/線型/填色）全部抄圖表的一份全域 activeStyle
 * （chart.getDrawingStyle() / chart.setDrawingStyle()）。畫圖設定對話框的
 * 「儲存為預設」只會存 options（這幾個工具的 options 沒有 color），所以沒辦法用 UI
 * 讓單一工具固定用某個顏色。
 *
 * 這裡在 chart 的 get/setDrawingStyle 外面包一層：
 * - base：全域繪圖樣式（圖表「繪圖樣式」面板 + sync.js 跨裝置同步的那份）
 * - 目前選中的工具在 TOOL_COLORS 內 → 實際 activeStyle 疊上該顏色（新畫的圖會抄它）
 * - getDrawingStyle() 只回 base，sync.js 的 drawingStyle 輪詢就不會把工具覆蓋
 *   誤當成全域樣式存到伺服器
 * - 畫完後圖表會把工具設回 null（drawingToolChange），activeStyle 自動回到 base
 * - 填色不用另外處理：預設 fillColor（藍色 tint LINE_TINT_FILL）會被 ownFillColor()
 *   視為「跟著線色」，改 color 為灰色，填色自動變灰色 tint
 *
 * 必須在 attachStateSync(widget, sync) 之前呼叫（之後 sync 的 setDrawingStyle 才會走這裡）。
 */

const TOOL_COLORS = {
  horizontalLine: '#8c8c8c',
  horizontalRay: '#8c8c8c',
  rectangle: '#8c8c8c',
  text: '#8c8c8c',
  trendLine: '#8c8c8c',
  path: '#8c8c8c',
}

export function applyDrawingToolColors(chart) {
  if (!chart || typeof chart.getDrawingStyle !== 'function' || typeof chart.setDrawingStyle !== 'function') return
  if (chart.__mkdToolColors) return
  chart.__mkdToolColors = true

  const setStyle = chart.setDrawingStyle.bind(chart)
  const getStyle = chart.getDrawingStyle.bind(chart)

  let base = { ...(getStyle() ?? {}) }
  let tool = null
  try {
    tool = typeof chart.getDrawingTool === 'function' ? chart.getDrawingTool() : null
  } catch {
    tool = null
  }

  const styleForTool = () => {
    const color = tool ? TOOL_COLORS[tool] : null
    return color ? { ...base, color } : { ...base }
  }

  const apply = () => {
    try {
      setStyle(styleForTool())
    } catch {
      /* 圖表已毀壞時就算了 */
    }
  }

  // 圖表「繪圖樣式」面板 / sync.js 套用遠端樣式：更新全域樣式，再依目前工具疊上顏色
  chart.setDrawingStyle = (style) => {
    if (!style || typeof style !== 'object') return
    base = { ...base, ...style }
    apply()
  }

  // sync.js 輪詢 getDrawingStyle：只回全域樣式，避免把工具覆蓋同步出去
  chart.getDrawingStyle = () => ({ ...base })

  if (typeof chart.on === 'function') {
    chart.on('drawingToolChange', (event) => {
      const next = event?.payload?.tool ?? null
      if (next === tool) return
      tool = next
      apply()
    })
  }

  apply()
}
