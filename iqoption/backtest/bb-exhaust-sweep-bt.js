// MULTI-DAY BACKTEST — EXHAUST threshold (BB_K_EXHAUST) = 2.5 / 2.75 / 3.0 under current cfg (bb-breakout, K=1
// breakout, σ≥0.5 gate, run 3-3, expand off, min-width off, 9 assets). Entry window = [1.5σ, K_exhaust σ] from mean.
// Lower exhaust = cut the near-exhaustion breakouts (the 2.5–3σ slice). Reports IS/OOS/ALL WR + count per threshold,
// plus the WR of the slices that get cut. breakeven 53.2%. Alignment: s.cur=from=t; settle M.get(t+60).c vs M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, SIGMA_MIN = 0.5, RUN_MIN = 3, RUN_MAX = 3;  // current cfg
const EXHAUSTS = [2.5, 2.75, 3.0];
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

  // collect signals with their σ-distance-from-mean D (>=1.5 due to σ≥0.5 gate), no upper cap yet
  const SIG = [];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    for (const t of [...M.keys()].sort((a,b)=>a-b)) {
      const cd = M.get(t); const s = stats(M, t); if (!cd || !s || s.sd <= 0) continue;
      const dir = cd.c > s.mean + K*s.sd ? 'HIGHER' : cd.c < s.mean - K*s.sd ? 'LOWER' : null; if (!dir) continue;  // breakout K=1
      const D = Math.abs(cd.c - s.mean) / s.sd;
      if (D - 1 < SIGMA_MIN) continue;  // σ≥0.5 gate  → D >= 1.5
      if (runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') < RUN_MIN || runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') > RUN_MAX) continue;
      const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;
      SIG.push({ t, D, win:(dir === 'HIGHER') === (nxt.c > cd.c) });
    }
  }
  const agg = arr => { const w = a => [a.filter(s=>s.win).length, a.length]; return { is:w(arr.filter(s=>s.t<split)), oos:w(arr.filter(s=>s.t>=split)), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';
  const base = SIG.length;

  console.log(`\n=== EXHAUST threshold sweep · current cfg (K=1, σ≥0.5, run 3-3, expand/min-width off) · ${days} days · breakeven 53.2% ===`);
  console.log(`entry window = [1.5σ, K_exhaust σ] from the mean. lower K_exhaust = cut near-exhaustion breakouts.\n`);
  console.log(`  K_exhaust   IS WR (n)          OOS WR (n)         ALL WR (n)            %kept`);
  for (const ke of EXHAUSTS) {
    const f = SIG.filter(s => s.D < ke); const a = agg(f);
    console.log(`  <${ke.toFixed(2)}σ    ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(4)})   ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(4)})   ${pc(a.all).padStart(6)}±${ci(a.all)} (${String(a.all[1]).padStart(4)})   ${(100*a.all[1]/base).toFixed(0)}%`);
  }
  console.log(`\n  near-exhaustion slices that get CUT (these are what tightening removes):`);
  for (const [lo,hi] of [[2.5,2.75],[2.75,3.0],[2.5,3.0]]) { const f = SIG.filter(s=>s.D>=lo&&s.D<hi); const a=agg(f); console.log(`    [${lo}σ, ${hi}σ): ${pc(a.all)} WR (n=${a.all[1]})`); }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
