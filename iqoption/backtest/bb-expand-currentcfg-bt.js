// MULTI-DAY BACKTEST — BB_EXPAND ON vs OFF under the CURRENT live config (bb-breakout, BB(20,K=1), 3σ exhaustion,
// min-width 0.0003, the live 9 assets), for BOTH run gates 2-2 and 3-3. Pulls ~5 days of 1-min candles per asset,
// scans every candle as s.cur, IS/OOS split by the midpoint of the covered range. Pooled signal WR (not a re-ladder).
// s.cur = candle from=t; band/run end at t; settles M.get(t+60).c vs M.get(t).c. breakeven ≈ 53.2%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, BB_MIN_WIDTH = 0.0003, BB_K_EXHAUST = 3;
const BLOCKS = Number(process.env.BLOCKS || 13);   // 13 × 10h ≈ 5.4 days of candles back from now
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
  const band = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; const sd = Math.sqrt(v/N); return { mean, sd, upper:mean+K*sd, lower:mean-K*sd, bw:(2*K*sd)/mean }; };
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; const col = cd.c > cd.o ? 'GREEN' : cd.c < cd.o ? 'RED' : 'DOJI'; if (col === want) r++; else break; } return r; };

  // global time range for IS/OOS split
  let tMin = Infinity, tMax = -Infinity;
  for (const id of IDS) { const M = got[id]; if (!M) continue; for (const f of M.keys()) { if (f < tMin) tMin = f; if (f > tMax) tMax = f; } }
  const split = tMin + (tMax - tMin) * 0.6;   // first 60% IS, last 40% OOS
  const days = ((tMax - tMin) / 86400).toFixed(1);

  // collect all signals (with run length + expand pass) once; bucket later
  const SIG = [];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    const ts = [...M.keys()].sort((a,b)=>a-b);
    for (const t of ts) {
      const cd = M.get(t); const bnd = band(M, t); if (!bnd) continue;
      if ((K * bnd.sd) / bnd.mean < BB_MIN_WIDTH) continue;
      const dir = cd.c > bnd.upper ? 'HIGHER' : cd.c < bnd.lower ? 'LOWER' : null; if (!dir) continue;
      const upE = bnd.mean + BB_K_EXHAUST*bnd.sd, loE = bnd.mean - BB_K_EXHAUST*bnd.sd;
      if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) continue;
      const run = runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED');
      const b3 = band(M, t - 180); const expandPass = b3 ? (bnd.bw > b3.bw) : true;
      const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;
      SIG.push({ t, run, expandPass, win:(dir === 'HIGHER') === (nxt.c > cd.c) });
    }
  }
  const agg = arr => { const is = arr.filter(s => s.t < split), oos = arr.filter(s => s.t >= split);
    const w = a => [a.filter(s=>s.win).length, a.length];
    return { is:w(is), oos:w(oos), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';

  console.log(`\n=== BB_EXPAND ON vs OFF · current cfg (bb-breakout, K=1, 3σ exhaust, 9 assets) · ${days} days · breakeven 53.2% ===`);
  console.log(`IS = first 60% of the window · OOS = last 40%.  WR (n).  expand OFF = the run-gated set with NO expand filter.\n`);
  for (const [rmin, rmax, label] of [[2,2,'run 2-2'],[3,3,'run 3-3']]) {
    const inRun = SIG.filter(s => s.run >= rmin && s.run <= rmax);
    const on = inRun.filter(s => s.expandPass);              // expand ON
    const off = inRun;                                       // expand OFF (no expand gate)
    const marg = inRun.filter(s => !s.expandPass);           // signals expand BLOCKS
    const aOn = agg(on), aOff = agg(off), aM = agg(marg);
    console.log(`── ${label} ──`);
    console.log(`  expand ON : IS ${pc(aOn.is).padStart(6)} (${String(aOn.is[1]).padStart(4)})  OOS ${pc(aOn.oos).padStart(6)} (${String(aOn.oos[1]).padStart(4)})  ALL ${pc(aOn.all).padStart(6)}±${ci(aOn.all)} (${aOn.all[1]})`);
    console.log(`  expand OFF: IS ${pc(aOff.is).padStart(6)} (${String(aOff.is[1]).padStart(4)})  OOS ${pc(aOff.oos).padStart(6)} (${String(aOff.oos[1]).padStart(4)})  ALL ${pc(aOff.all).padStart(6)}±${ci(aOff.all)} (${aOff.all[1]})`);
    console.log(`  Δ(off-on) ALL: ${(parseFloat(pc(aOff.all))-parseFloat(pc(aOn.all))).toFixed(1)}pp   ·   signals expand BLOCKS: ${aM.all[1]} @ ${pc(aM.all)} WR (these are the ones expand-off ADDS back)\n`);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
