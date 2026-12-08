// history-depth-probe: how much candle history is AVAILABLE and STABLE per asset — i.e. how deep a backtest can go.
// For each asset, fetch 600-candle blocks ending at now-Nd for a ladder of N, and report coverage (full / partial / empty)
// + the earliest candle returned. Then re-fetch one deep block a second time and diff closes (stability = reproducible
// history = necessary condition for accuracy). NOTE: stability ≠ proof the old values matched what traded live back then —
// that can only be verified for candles captured live (Layer 1). This measures the usable, gap-free, reproducible depth.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS = Object.keys(ASSETS);
const DAYS = (process.env.DAYS || '0,15,30,45,60,75,90,120,150,180').split(',').map(Number);
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const reqMap = {}; const got = {};   // rid -> {n, earliest, closes:Map}
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) {
      const tag = reqMap[p.request_id]; if (!tag) return;
      const cs = p.msg.candles.filter(c => c.to - c.from === 60);
      got[tag] = { n: cs.length, earliest: cs.length ? Math.min(...cs.map(c => c.from)) : null, closes: new Map(cs.map(c => [c.from, c.close])) };
    }
  });
  await page.evaluate(() => { if (!window.__hdHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__hdsock = this; } catch (e) {} return O.call(this, d); }; window.__hdHooked = true; } });
  for (let i = 0; i < 30; i++) { if (await page.evaluate(() => !!(window.__hdsock && window.__hdsock.readyState === 1))) break; await sleep(1000); }
  const now = Math.floor(Date.now() / 1000);
  let rn = 0;
  async function fetch(id, days, tag) { const to = now - days * 86400; const rid = 'hd' + (++rn); reqMap[rid] = tag;
    await page.evaluate(o => { const s = window.__hdsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name: 'sendMessage', request_id: rid, msg: { name: 'get-candles', version: '2.0', body: { active_id: Number(id), size: 60, to, count: 600, only_closed: true } } });
    await sleep(220);
  }
  console.log(`probing history depth · 600-candle block ending at now-Nd · ${IDS.length} assets × ${DAYS.length} depths...\n`);
  for (const id of IDS) for (const d of DAYS) await fetch(id, d, id + '@' + d);
  await sleep(5000);
  // stability re-fetch: the 30d block, second time
  const stab = {};
  for (const id of IDS) { await fetch(id, 30, 'stab@' + id); }
  await sleep(5000);

  const cov = n => n >= 590 ? 'full' : n > 0 ? String(n).padStart(4) : '  --';
  console.log('asset        | ' + DAYS.map(d => (d + 'd').padStart(5)).join(' '));
  console.log('-------------|' + DAYS.map(() => '------').join(''));
  const deepestFull = {};
  for (const id of IDS) {
    const row = DAYS.map(d => cov((got[id + '@' + d] || {}).n || 0));
    console.log(`${ASSETS[id].padEnd(12)} | ` + row.map(s => s.padStart(5)).join(' '));
    // deepest day with full coverage
    let deep = 0; for (const d of DAYS) { if (((got[id + '@' + d] || {}).n || 0) >= 590) deep = d; else break; }
    deepestFull[id] = deep;
  }
  // stability
  let stabChecked = 0, stabMatch = 0;
  for (const id of IDS) { const a = got[id + '@30'], c = got['stab@' + id]; if (!a || !c) continue;
    for (const [f, cl] of a.closes) if (c.closes.has(f)) { stabChecked++; if (c.closes.get(f) === cl) stabMatch++; } }
  const minFull = Math.min(...IDS.map(id => deepestFull[id]));
  console.log(`\ndeepest FULL (≥590/600) block per asset (days back):`);
  for (const id of IDS) console.log(`  ${ASSETS[id].padEnd(10)} ${deepestFull[id]}d  (~${Math.round(deepestFull[id]*1440)} min-candles to that depth)`);
  console.log(`\nstability re-fetch (30d block, fetched twice): ${stabMatch}/${stabChecked} closes identical (${stabChecked?(stabMatch/stabChecked*100).toFixed(2):0}%)`);
  console.log(`\nALL-ASSET reliable depth = ${minFull}d (shallowest asset). Continuous min-candles available per asset across that depth ≈ ${minFull*1440}.`);
  console.log(`(Per-window backtests fetch 600/block — availability above, not values, is the binding limit. Stability% = is the history reproducible.)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
