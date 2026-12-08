// Passive measurement: attaches a SECOND CDP session to the running traderoom page and records the ARRIVAL time of
// every inbound `digital-option-client-price-generated` frame, per asset. Computes the inter-frame gap distribution
// (median / p90 / p95 / p99 / max) — the empirical basis for the quote-age stale threshold. Read-only; sends nothing,
// places nothing, does not touch the live bot. The guard's HARD_STALE_MS should sit comfortably above normal p99.
const { chromium } = require('playwright-core');
const WINDOW_MS = Number(process.env.MEASURE_MS || 150000);
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const pct = (arr, p) => { if (!arr.length) return 0; const s = [...arr].sort((a, b) => a - b); return s[Math.min(s.length - 1, Math.floor(p / 100 * s.length))]; };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  console.log('attached to:', page.url());
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const last = {}, gaps = {}, bigGaps = [];     // per-asset last-arrival ms, gap arrays; global list of >5s gaps
  for (const id in ASSETS) gaps[id] = [];
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string' || !pl.includes('digital-option-client-price-generated')) return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name !== 'digital-option-client-price-generated' || !p.msg) return;
    const id = p.msg.asset_id; if (!gaps[id]) return;
    const now = Date.now();
    if (last[id] != null) { const g = now - last[id]; gaps[id].push(g); if (g > 5000) bigGaps.push({ id, g, t: now }); }
    last[id] = now;
  });
  console.log(`measuring inbound price-frame gaps for ${WINDOW_MS / 1000}s...\n`);
  await new Promise(r => setTimeout(r, WINDOW_MS));
  console.log('=== per-asset inbound price-frame gap (ms) ===');
  console.log('asset        | frames | median | p90  | p95  | p99   | max');
  console.log('-------------|--------|--------|------|------|-------|------');
  const allGaps = [];
  for (const id in ASSETS) {
    const g = gaps[id]; allGaps.push(...g);
    console.log(`${ASSETS[id].padEnd(12)} | ${String(g.length + 1).padStart(6)} | ${String(pct(g,50)).padStart(6)} | ${String(pct(g,90)).padStart(4)} | ${String(pct(g,95)).padStart(4)} | ${String(pct(g,99)).padStart(5)} | ${String(g.length?Math.max(...g):0).padStart(5)}`);
  }
  console.log('-------------|--------|--------|------|------|-------|------');
  console.log(`ALL          | ${String(allGaps.length).padStart(6)} | ${String(pct(allGaps,50)).padStart(6)} | ${String(pct(allGaps,90)).padStart(4)} | ${String(pct(allGaps,95)).padStart(4)} | ${String(pct(allGaps,99)).padStart(5)} | ${String(allGaps.length?Math.max(...allGaps):0).padStart(5)}`);
  console.log(`\n=== gaps > 5s (${bigGaps.length}) ===`);
  for (const x of bigGaps.sort((a,b)=>b.g-a.g).slice(0,12)) console.log(`  ${ASSETS[x.id].padEnd(10)} ${(x.g/1000).toFixed(1)}s`);
  console.log(`\nguidance: HARD_STALE_MS should clear normal p99 with margin. Minute-boundary deadtime gaps are expected`);
  console.log(`(prices pause in the last ~30s before expiry) but don't matter — we never place during deadtime anyway.`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
