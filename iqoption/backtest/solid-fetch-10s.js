// SOLID RESEARCH phase 4a — 10-second candle fetch for Blitz horizon scan (7 days × 10 OTC actives).
const { chromium } = require('playwright-core');
const fs = require('fs'), path = require('path');
const ASSETS = {2452:'OpenAI-OTC',2451:'Anthropic-OTC',2443:'SpaceX-OTC',2415:'Coffee-OTC',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR-OTC',2319:'MAG7-OTC'};
const IDS = Object.keys(ASSETS).map(Number);
const TF = 10, DAYS = Number(process.env.DAYS || 7);
const OUT = path.join(__dirname, '..', 'logs', 'solid-candles-10s.json');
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
  if (!sockOk) { console.error('NO WS SOCKET'); process.exit(1); }
  const send = o => page.evaluate(x => { const s = window.__sfsock; if (s && s.readyState === 1) s.send(JSON.stringify(x)); }, o);
  let rid = 0; const t0 = Date.now();
  const now = Math.floor(Date.now() / 1000);
  const BLOCK = 600 * TF;                              // 6000 s per request
  const total = Math.ceil(DAYS * 86400 / BLOCK);
  for (let blk = 0; blk < total; blk++) {
    const to = now - blk * BLOCK;
    for (const id of IDS) { const r = 'sx' + (++rid); reqMap[r] = id;
      await send({ name: 'sendMessage', request_id: r, msg: { name: 'get-candles', version: '2.0', body: { active_id: id, size: TF, to, count: 600, only_closed: true } } });
      await new Promise(z => setTimeout(z, 40)); }
    if (blk % 20 === 19) console.error(`block ${blk + 1}/${total} · ${recv} responses · ${((Date.now() - t0) / 1000).toFixed(0)}s`);
  }
  console.error('settling 20s…'); await new Promise(r => setTimeout(r, 20000));
  const bars = {}; let tot = 0;
  for (const id of IDS) { const M = got[id]; if (!M || !M.size) continue;
    bars[id] = [...M.entries()].sort((a, b) => a[0] - b[0]).map(([f, v]) => [f, ...v]); tot += M.size; }
  fs.writeFileSync(OUT, JSON.stringify({ fetchedAt: new Date().toISOString(), tf: TF, assets: ASSETS, bars }));
  console.error(`wrote ${OUT} · ${tot} bars`);
  for (const id of IDS) { const n = bars[id] ? bars[id].length : 0; const span = n ? ((bars[id][n - 1][0] - bars[id][0][0]) / 86400).toFixed(1) : '0'; console.error(`  ${String(ASSETS[id]).padEnd(14)} ${String(n).padStart(7)} bars · ${span}d`); }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
