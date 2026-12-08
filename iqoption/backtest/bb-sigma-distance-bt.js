// MULTI-DAY BACKTEST — σ-DISTANCE GATE. Under current cfg (bb-breakout, BB(20,K=1), 3σ exhaust, run 3-3, expand off,
// min-width off, 9 assets), require the breakout close to clear the 1σ band by >= THRESH σ before entering.
// σ-beyond = HIGHER:(close-upper)/sd · LOWER:(lower-close)/sd  (0 = just touched the band; current rule = 0).
// Tests thresholds 0/0.1/0.25/0.5/0.75/1.0. Reports IS/OOS/ALL WR + signal count kept. breakeven 53.2%.
// Alignment: s.cur=from=t; band/run end at t; settle M.get(t+60).c vs strike M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, BB_K_EXHAUST = 3, RUN_MIN = 3, RUN_MAX = 3;
const BLOCKS = Number(process.env.BLOCKS || 13);
const THRESHOLDS = [0, 0.1, 0.25, 0.5, 0.75, 1.0];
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
  const band = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; const sd = Math.sqrt(v/N); return { mean, sd, upper:mean+K*sd, lower:mean-K*sd }; };
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; const col = cd.c > cd.o ? 'GREEN' : cd.c < cd.o ? 'RED' : 'DOJI'; if (col === want) r++; else break; } return r; };

  let tMin = Infinity, tMax = -Infinity;
  for (const id of IDS) { const M = got[id]; if (!M) continue; for (const f of M.keys()) { if (f < tMin) tMin = f; if (f > tMax) tMax = f; } }
  const split = tMin + (tMax - tMin) * 0.6; const days = ((tMax - tMin) / 86400).toFixed(1);

  const SIG = [];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    for (const t of [...M.keys()].sort((a,b)=>a-b)) {
      const cd = M.get(t); const bnd = band(M, t); if (!bnd || bnd.sd <= 0) continue;
      const dir = cd.c > bnd.upper ? 'HIGHER' : cd.c < bnd.lower ? 'LOWER' : null; if (!dir) continue;
      const upE = bnd.mean + BB_K_EXHAUST*bnd.sd, loE = bnd.mean - BB_K_EXHAUST*bnd.sd;
      if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) continue;
      const run = runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED'); if (run < RUN_MIN || run > RUN_MAX) continue;
      const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;
      const sigBeyond = dir === 'HIGHER' ? (cd.c - bnd.upper)/bnd.sd : (bnd.lower - cd.c)/bnd.sd;
      SIG.push({ t, sigBeyond, win:(dir === 'HIGHER') === (nxt.c > cd.c) });
    }
  }
  const agg = arr => { const w = a => [a.filter(s=>s.win).length, a.length]; return { is:w(arr.filter(s=>s.t<split)), oos:w(arr.filter(s=>s.t>=split)), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';
  const base = SIG.length;

  console.log(`\n=== σ-DISTANCE GATE · current cfg (run 3-3, expand off, min-width off, K=1) · ${days} days · breakeven 53.2% ===`);
  console.log(`require close to clear the 1σ band by >= THRESH σ.  THRESH=0 is the current rule.\n`);
  console.log(`  THRESH    IS WR (n)          OOS WR (n)         ALL WR (n)            %kept`);
  for (const th of THRESHOLDS) {
    const f = SIG.filter(s => s.sigBeyond >= th); const a = agg(f);
    console.log(`  >=${th.toFixed(2)}σ   ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(4)})   ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(4)})   ${pc(a.all).padStart(6)}±${ci(a.all)} (${String(a.all[1]).padStart(4)})   ${(100*a.all[1]/base).toFixed(0).padStart(3)}%`);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
