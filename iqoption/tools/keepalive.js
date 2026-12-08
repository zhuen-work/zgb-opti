// Keep trade-room feeds from freezing: periodically click a SAFE spot in each
// chart's plot area (far from HIGHER/LOWER buttons, which sit on the RIGHT edge
// of each chart).
//
// The IQ Option Quadcode platform renders ALL charts into a SINGLE WebGL canvas
// (no per-chart DOM nodes), so we can't auto-derive per-chart rects from the DOM.
// Instead, we compute a grid from:
//   1. The canvas's actual bounding rect (handles any window size)
//   2. A grid spec (rows × cols) — defaults to 3x3 to match the current 9-chart layout
// then click the SAFE LEFT zone of each cell (right ~30% reserved for trade panel).
//
// Safety model:
//   - Trade panel (invest + HIGHER + LOWER) is ALWAYS on the RIGHT edge of each
//     chart cell, so any click in the LEFT zone (default 8-30% of cell width) is
//     button-safe.
//   - PROBE mode logs grid + spots without clicking, so you can verify before arming.
//   - Validates: canvas exists, cell size sane (>200×100), spots inside canvas.
//
// Env:
//   KEEPALIVE_MS              click interval ms (default 40000)
//   KEEPALIVE_PROBE=1         log spots, do NOT click (one-shot, exits)
//   KEEPALIVE_GRID=ROWSxCOLS  grid layout (default '3x3'; use '2x3' for 6-chart, '1x1' for solo)
//   KEEPALIVE_HEADER_PX       skip top N pixels of canvas (top toolbar; default 30)
//   KEEPALIVE_FOOTER_PX       skip bottom N pixels of canvas (orders panel; default 230)
//   KEEPALIVE_SIDE_PX         skip left N pixels of canvas (left sidebar; default 0)
//   KEEPALIVE_LEFT_FRAC       click point as fraction of cell width from left (default 0.12)
//   KEEPALIVE_TRADE_RIGHT_FRAC right fraction of cell reserved for trade panel (default 0.35)
const { chromium } = require('playwright-core');
const fs = require('fs');
const LOG = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\keepalive.log';
const INTERVAL = Number(process.env.KEEPALIVE_MS || 40000);
const PROBE = process.env.KEEPALIVE_PROBE === '1';
const GRID = (process.env.KEEPALIVE_GRID || '3x3').toLowerCase();
const HEADER_PX = Number(process.env.KEEPALIVE_HEADER_PX || 30);
const FOOTER_PX = Number(process.env.KEEPALIVE_FOOTER_PX || 230);
const SIDE_PX = Number(process.env.KEEPALIVE_SIDE_PX || 0);
const LEFT_FRAC = Number(process.env.KEEPALIVE_LEFT_FRAC || 0.12);
const TRADE_RIGHT_FRAC = Number(process.env.KEEPALIVE_TRADE_RIGHT_FRAC || 0.35);

const log = (m) => fs.appendFileSync(LOG, new Date().toISOString() + ' ' + m + '\n');

function parseGrid(s) {
  const m = s.match(/^(\d+)x(\d+)$/);
  if (!m) throw new Error(`bad grid spec "${s}" — expected ROWSxCOLS like "3x3"`);
  return { rows: Number(m[1]), cols: Number(m[2]) };
}

async function deriveSpots(page) {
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
  if (!canvasRect) throw new Error('no trade-room canvas found (>=400x300)');

  const { rows, cols } = parseGrid(GRID);
  const usableX = canvasRect.x + SIDE_PX;
  const usableY = canvasRect.y + HEADER_PX;
  const usableW = canvasRect.w - SIDE_PX;
  const usableH = canvasRect.h - HEADER_PX - FOOTER_PX;
  const cellW = usableW / cols;
  const cellH = usableH / rows;

  if (cellW < 200) throw new Error(`cell width ${Math.round(cellW)}px too small (need >=200)`);
  if (cellH < 100) throw new Error(`cell height ${Math.round(cellH)}px too small (need >=100)`);

  const safeLeftX = cellW * LEFT_FRAC;             // click point from left edge of cell
  const safeRightX = cellW * (1 - TRADE_RIGHT_FRAC); // right boundary of safe zone (must be > safeLeftX)
  if (safeLeftX >= safeRightX) throw new Error(`safe zone collapsed (LEFT_FRAC ${LEFT_FRAC} vs 1-TRADE_RIGHT_FRAC ${1 - TRADE_RIGHT_FRAC})`);

  const spots = [];
  for (let r = 0; r < rows; r++) {
    for (let c = 0; c < cols; c++) {
      const cellLeft = usableX + c * cellW;
      const cellTop = usableY + r * cellH;
      spots.push({
        cx: Math.round(cellLeft + safeLeftX),
        cy: Math.round(cellTop + cellH / 2),
        cell: { row: r, col: c, left: Math.round(cellLeft), top: Math.round(cellTop), w: Math.round(cellW), h: Math.round(cellH) },
      });
    }
  }
  return { canvasRect, grid: { rows, cols }, cellW: Math.round(cellW), cellH: Math.round(cellH), spots };
}

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { log('no traderoom page'); process.exit(1); }

  const derived = await deriveSpots(page);
  log(`canvas ${derived.canvasRect.w}x${derived.canvasRect.h} @ (${derived.canvasRect.x},${derived.canvasRect.y})`);
  log(`grid ${derived.grid.rows}x${derived.grid.cols}  cell ${derived.cellW}x${derived.cellH}  left_frac=${LEFT_FRAC}  trade_right_frac=${TRADE_RIGHT_FRAC}`);
  for (const s of derived.spots) {
    log(`  spot (${s.cx},${s.cy}) — cell r${s.cell.row}c${s.cell.col} @ (${s.cell.left},${s.cell.top}) ${s.cell.w}x${s.cell.h}`);
  }

  if (PROBE) { log('PROBE mode — no clicks performed'); process.exit(0); }

  let i = 0, tickCount = 0;
  const REDERIVE_EVERY = 20; // re-derive periodically (handles layout changes)
  let spots = derived.spots;
  const tick = async () => {
    tickCount++;
    if (tickCount % REDERIVE_EVERY === 0) {
      try {
        const fresh = await deriveSpots(page);
        if (fresh.spots.length) { spots = fresh.spots; log(`re-derived ${spots.length} spots`); }
      } catch (e) { log('rederive err ' + e.message); }
    }
    const s = spots[i++ % spots.length];
    try {
      await page.mouse.move(s.cx, s.cy);
      await page.mouse.click(s.cx, s.cy);
      log(`click (${s.cx},${s.cy})`);
    } catch (e) { log('click err ' + e.message); }
  };
  log(`keepalive started; clicking ${spots.length} spots every ${INTERVAL / 1000}s`);
  await tick();
  setInterval(tick, INTERVAL);
})().catch(e => { try { log('ERROR ' + e.message); } catch (_) { } process.exit(1); });
