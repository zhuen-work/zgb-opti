// SOLID RESEARCH phase 0 — bulk 1-min candle fetch + disk cache (user goal 2026-07-04: L7 must not hit kill@6).
// Pulls BLOCKS×10h of 1-min candles for the union of: current digital roster + OTC blitz roster + default 18,
// writes logs/solid-candles.json { fetchedAt, assets:{id:name}, bars:{id:[[from,o,h,l,c],...]} }.
// Analysis is done OFFLINE by solid-*.js scripts — fetch once, sweep many times.
const { chromium } = require('playwright-core');
const fs = require('fs'), path = require('path');
const DIGITAL = {1383:'USDINR',2127:'EOSUSD',2155:'DASHUSD',2168:'NEARUSD',2181:'EURTHB',2201:'NOKJPY',2298:'USDBRL',2304:'LABUBUUSD',2323:'URANIUM',2402:'MU',2404:'GEV',2438:'USDCLP',2448:'HYPE'};
const OTC = {2452:'OpenAI-OTC',2451:'Anthropic-OTC',2415:'Coffee-OTC',2443:'SpaceX-OTC',1971:'US500',2149:'DOT',2300:'USDMXN-OTC',2313:'PLTR-OTC',2319:'MAG7-OTC',2414:'Cocoa-OTC',2416:'Cotton-OTC',2417:'Sugar-OTC',2431:'USD/SAR',2432:'USD/MYR',2436:'USD/PHP',1975:'SHIB',2141:'JUP',2265:'TRUMP'};
const DEF18 = {2045:'FR40',2048:'AUS200',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const ASSETS = {...DEF18, ...OTC, ...DIGITAL};
const IDS = Object.keys(ASSETS).map(Number);
const TF = 60, BLOCKS = Number(process.env.BLOCKS || 36);   // 36 × 10h = 15 days
const OUT = path.join(__dirname, '..', 'logs', 'solid-candles.json');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {}; let recv = 0;
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; recv++;
      if (!got[id]) got[id] = new Map();
      for (const c of p.msg.candles) if (c.to - c.from === TF) { const hi = c.max != null ? c.max : c.high, lo = c.min != null ? c.min : c.low; got[id].set(c.from, [c.open, hi, lo, c.close]); } } });
  await page.evaluate(() => { if (!window.__sf) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__sfsock = this; } catch (e) {} return O.call(this, d); }; window.__sf = true; } }).catch(() => {});
  let sockOk = false;
  for (let i = 0; i < 40; i++) { sockOk = await page.evaluate(() => !!(window.__sfsock && window.__sfsock.readyState === 1)); if (sockOk) break; await new Promise(r => setTimeout(r, 1000)); }
  if (!sockOk) { console.error('NO WS SOCKET — is the traderoom logged in + loaded?'); process.exit(1); }
  const send = o => page.evaluate(x => { const s = window.__sfsock; if (s && s.readyState === 1) s.send(JSON.stringify(x)); }, o);
  let rid = 0; const t0 = Date.now();
  for (let blk = 0; blk < BLOCKS; blk++) {
    const to = Math.floor(Date.now() / 1000) - blk * 36000;
    for (const id of IDS) { const r = 'sf' + (++rid); reqMap[r] = id;
      await send({ name: 'sendMessage', request_id: r, msg: { name: 'get-candles', version: '2.0', body: { active_id: id, size: TF, to, count: 600, only_closed: true } } });
      await new Promise(z => setTimeout(z, 45)); }
    if (blk % 6 === 5) console.error(`block ${blk + 1}/${BLOCKS} sent · ${recv} responses · ${((Date.now() - t0) / 1000).toFixed(0)}s`);
  }
  console.error('all sent, settling 20s…'); await new Promise(r => setTimeout(r, 20000));
  const bars = {}; let total = 0;
  for (const id of IDS) { const M = got[id]; if (!M || !M.size) continue;
    bars[id] = [...M.entries()].sort((a, b) => a[0] - b[0]).map(([f, v]) => [f, ...v]); total += M.size; }
  fs.writeFileSync(OUT, JSON.stringify({ fetchedAt: new Date().toISOString(), tf: TF, assets: ASSETS, bars }));
  console.error(`\nwrote ${OUT} · ${total} bars · ${Object.keys(bars).length}/${IDS.length} assets`);
  for (const id of IDS) { const n = bars[id] ? bars[id].length : 0; const span = n ? ((bars[id][n-1][0] - bars[id][0][0]) / 86400).toFixed(1) : '0'; console.error(`  ${String(ASSETS[id]).padEnd(14)} ${String(n).padStart(6)} bars · ${span}d`); }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
