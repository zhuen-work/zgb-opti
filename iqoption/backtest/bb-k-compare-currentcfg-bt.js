// MULTI-DAY BACKTEST — BB_K = 1 vs 1.25 vs 1.5 (Bollinger band-width multiplier) under current cfg
// (bb-breakout, 3σ exhaust, run 3-3, expand off, min-width off, 9 assets). Wider K → breakout needs a bigger move
// past the band → fewer, stronger signals. Reports IS/OOS/ALL WR + count for each K. breakeven 53.2%.
// Alignment: s.cur=from=t; band/run end at t; settle M.get(t+60).c vs strike M.get(t).c. exhaust = beyond mean±3σ.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, BB_K_EXHAUST = 3, RUN_MIN = 3, RUN_MAX = 3;
const KS = [1.0, 1.25, 1.5];
const BLOCKS = Number(process.env.BLOCKS || 13);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  let rn = 0;
  for (let blk = 0; blk < BLOCKS; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of IDS) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 120)); } }
  await new Promise(r => setTimeout(r, 6000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; const col = cd.c > cd.o ? 'GREEN' : cd.c < cd.o ? 'RED' : 'DOJI'; if (col === want) r++; else break; } return r; };

  let tMin = Infinity, tMax = -Infinity;
  for (const id of IDS) { const M = got[id]; if (!M) continue; for (const f of M.keys()) { if (f < tMin) tMin = f; if (f > tMax) tMax = f; } }
  const split = tMin + (tMax - tMin) * 0.6; const days = ((tMax - tMin) / 86400).toFixed(1);

  function run(K) {
    const out = [];
    for (const id of IDS) { const M = got[id]; if (!M) continue;
      for (const t of [...M.keys()].sort((a,b)=>a-b)) {
        const cd = M.get(t); const s = stats(M, t); if (!cd || !s || s.sd <= 0) continue;
        const upper = s.mean + K*s.sd, lower = s.mean - K*s.sd;
        const dir = cd.c > upper ? 'HIGHER' : cd.c < lower ? 'LOWER' : null; if (!dir) continue;
        const upE = s.mean + BB_K_EXHAUST*s.sd, loE = s.mean - BB_K_EXHAUST*s.sd;
        if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) continue;
        if (runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') < RUN_MIN || runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') > RUN_MAX) continue;
        const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;
        out.push({ t, win:(dir === 'HIGHER') === (nxt.c > cd.c) });
      }
    }
    return out;
  }
  const agg = arr => { const w = a => [a.filter(s=>s.win).length, a.length]; return { is:w(arr.filter(s=>s.t<split)), oos:w(arr.filter(s=>s.t>=split)), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';

  console.log(`\n=== BB_K sweep · current cfg (run 3-3, 3σ exhaust, expand off, min-width off) · ${days} days · breakeven 53.2% ===\n`);
  console.log(`  K       IS WR (n)          OOS WR (n)         ALL WR (n)            signals/day`);
  for (const K of KS) {
    const a = agg(run(K));
    console.log(`  ${K.toFixed(2).padEnd(5)}  ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(4)})   ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(4)})   ${pc(a.all).padStart(6)}±${ci(a.all)} (${String(a.all[1]).padStart(4)})   ${(a.all[1]/days).toFixed(0)}`);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
