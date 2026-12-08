// Inject a visible overlay marking each keepalive click-spot, screenshot the
// trade room, then remove the overlay. Use this to visually verify that the
// computed spots land in safe chart areas (not on HIGHER/LOWER buttons) before
// enabling KEEPALIVE_AUTO_ARM=1.
//
// Reads the same env vars as tools/keepalive.js to compute spots, then draws
// 30px red bullseye markers at each one in a top-layer overlay div. Markers are
// pointer-events:none so they cannot intercept clicks; we remove them before
// exit anyway.
//
// Usage:
//   node tools/keepalive-overlay-shot.js
//   KEEPALIVE_GRID=2x3 node tools/keepalive-overlay-shot.js   (for 6-chart layout)
//
// Output: C:\Users\Zhu-En\zgb-opti\iqoption\logs\keepalive-overlay.png
const { chromium } = require('playwright-core');
const OUT = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\keepalive-overlay.png';
const GRID = (process.env.KEEPALIVE_GRID || '3x3').toLowerCase();
const HEADER_PX = Number(process.env.KEEPALIVE_HEADER_PX || 30);
const FOOTER_PX = Number(process.env.KEEPALIVE_FOOTER_PX || 230);
const SIDE_PX = Number(process.env.KEEPALIVE_SIDE_PX || 0);
const LEFT_FRAC = Number(process.env.KEEPALIVE_LEFT_FRAC || 0.12);
const TRADE_RIGHT_FRAC = Number(process.env.KEEPALIVE_TRADE_RIGHT_FRAC || 0.35);

function parseGrid(s) {
  const m = s.match(/^(\d+)x(\d+)$/);
  if (!m) throw new Error('bad grid "' + s + '"');
  return { rows: Number(m[1]), cols: Number(m[2]) };
}

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { console.error('no traderoom page'); process.exit(1); }

  const canvasRect = await page.evaluate(() => {
    let biggest = null;
    for (const c of document.querySelectorAll('canvas')) {
      const r = c.getBoundingClientRect();
      if (r.width < 400 || r.height < 300) continue;
      if (!biggest || r.width * r.height > biggest.w * biggest.h) {
        biggest = { x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height) };
      }
    }
    return biggest;
  });
  if (!canvasRect) { console.error('no canvas'); process.exit(1); }

  const { rows, cols } = parseGrid(GRID);
  const usableX = canvasRect.x + SIDE_PX;
  const usableY = canvasRect.y + HEADER_PX;
  const cellW = (canvasRect.w - SIDE_PX) / cols;
  const cellH = (canvasRect.h - HEADER_PX - FOOTER_PX) / rows;
  const safeLeftX = cellW * LEFT_FRAC;
  const tradeRightX = cellW * (1 - TRADE_RIGHT_FRAC);

  const spots = [];
  const safeZones = [];
  for (let r = 0; r < rows; r++) {
    for (let c = 0; c < cols; c++) {
      const cellLeft = usableX + c * cellW;
      const cellTop = usableY + r * cellH;
      spots.push({ cx: Math.round(cellLeft + safeLeftX), cy: Math.round(cellTop + cellH / 2), row: r, col: c });
      safeZones.push({
        x: Math.round(cellLeft),
        y: Math.round(cellTop),
        w: Math.round(tradeRightX),
        h: Math.round(cellH),
        tradePanelX: Math.round(cellLeft + tradeRightX),
        tradePanelW: Math.round(cellW - tradeRightX),
      });
    }
  }

  console.log(`canvas ${canvasRect.w}x${canvasRect.h} @ (${canvasRect.x},${canvasRect.y})`);
  console.log(`grid ${rows}x${cols}  cell ${Math.round(cellW)}x${Math.round(cellH)}  ${spots.length} spots`);

  // Inject overlay
  await page.evaluate(({ spots, safeZones }) => {
    const overlay = document.createElement('div');
    overlay.id = '__keepalive_overlay__';
    overlay.style.cssText = 'position:fixed;left:0;top:0;width:100vw;height:100vh;pointer-events:none;z-index:2147483647;';
    document.body.appendChild(overlay);
    // Safe zone (green tint) + trade panel zone (red tint) per cell
    for (const z of safeZones) {
      const safe = document.createElement('div');
      safe.style.cssText = `position:absolute;left:${z.x}px;top:${z.y}px;width:${z.w}px;height:${z.h}px;background:rgba(0,255,0,0.10);border:1px dashed rgba(0,200,0,0.6);box-sizing:border-box;`;
      overlay.appendChild(safe);
      const danger = document.createElement('div');
      danger.style.cssText = `position:absolute;left:${z.tradePanelX}px;top:${z.y}px;width:${z.tradePanelW}px;height:${z.h}px;background:rgba(255,0,0,0.10);border:1px dashed rgba(220,0,0,0.6);box-sizing:border-box;`;
      overlay.appendChild(danger);
    }
    // Click-spot markers (red bullseye + label)
    spots.forEach((s, i) => {
      const dot = document.createElement('div');
      dot.style.cssText = `position:absolute;left:${s.cx - 15}px;top:${s.cy - 15}px;width:30px;height:30px;border-radius:50%;background:rgba(255,0,0,0.9);border:3px solid #fff;box-shadow:0 0 8px #000;`;
      overlay.appendChild(dot);
      const label = document.createElement('div');
      label.style.cssText = `position:absolute;left:${s.cx + 20}px;top:${s.cy - 10}px;background:#000;color:#fff;padding:2px 6px;font:bold 13px/1 monospace;border-radius:3px;`;
      label.textContent = `r${s.row}c${s.col} (${s.cx},${s.cy})`;
      overlay.appendChild(label);
    });
    // Legend
    const legend = document.createElement('div');
    legend.style.cssText = 'position:absolute;left:10px;bottom:10px;background:#000;color:#fff;padding:8px 12px;font:13px/1.4 monospace;border:1px solid #fff;border-radius:4px;';
    legend.innerHTML = `<b>keepalive overlay</b><br>🟢 safe-click zone &nbsp; 🔴 trade-panel zone (HIGHER/LOWER)<br>red dots = click points (${spots.length})`;
    overlay.appendChild(legend);
  }, { spots, safeZones });

  await new Promise(r => setTimeout(r, 200)); // let layout settle
  await page.screenshot({ path: OUT, timeout: 60000 });

  // Remove overlay
  await page.evaluate(() => {
    const el = document.getElementById('__keepalive_overlay__');
    if (el) el.remove();
  });

  console.log('saved: ' + OUT);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
