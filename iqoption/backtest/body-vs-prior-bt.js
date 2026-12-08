// MULTI-DAY BACKTEST — does the breakout candle's BODY vs the prior candle's body predict WR?
// Current cfg: bb-breakout K=1, σ≥0.5, exhaust 2.5, run 3-3, expand off, min-width off, 9 assets.
// C1 = breakout/signal candle (s.cur at t), C2 = prior candle (t-60). body = |close-open|.
// Buckets: body EXPANDING (C1body>C2body) vs contracting; plus body-ratio buckets. IS/OOS. breakeven 53.2%.
// Alignment: s.cur=from=t; settle M.get(t+60).c vs strike M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, SIGMA_MIN = 0.5, K_EXHAUST = 2.5, RUN_MIN = 3, RUN_MAX = 3;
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

  const SIG = [];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    for (const t of [...M.keys()].sort((a,b)=>a-b)) {
      const cd = M.get(t); const s = stats(M, t); if (!cd || !s || s.sd <= 0) continue;
      const dir = cd.c > s.mean + K*s.sd ? 'HIGHER' : cd.c < s.mean - K*s.sd ? 'LOWER' : null; if (!dir) continue;
      const D = Math.abs(cd.c - s.mean) / s.sd; if (D - 1 < SIGMA_MIN || D >= K_EXHAUST) continue;  // σ≥0.5 + exhaust 2.5
      if (runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') < RUN_MIN || runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') > RUN_MAX) continue;
      const c2 = M.get(t - 60); const nxt = M.get(t + 60); if (!c2 || !nxt || nxt.c === cd.c) continue;
      const b1 = Math.abs(cd.c - cd.o), b2 = Math.abs(c2.c - c2.o);
      SIG.push({ t, ratio: b2 > 0 ? b1/b2 : (b1 > 0 ? 99 : 1), win:(dir === 'HIGHER') === (nxt.c > cd.c) });
    }
  }
  const agg = arr => { const w = a => [a.filter(s=>s.win).length, a.length]; return { is:w(arr.filter(s=>s.t<split)), oos:w(arr.filter(s=>s.t>=split)), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';

  console.log(`\n=== Breakout-candle BODY vs prior candle's body · current cfg · ${days} days · ${SIG.length} signals · breakeven 53.2% ===\n`);
  const show = (lab, f) => { const a = agg(SIG.filter(f)); console.log(`  ${lab.padEnd(30)} IS ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(4)})  OOS ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(4)})  ALL ${pc(a.all).padStart(6)}±${ci(a.all)} (${a.all[1]})`); };
  console.log(`  -- expanding vs contracting --`);
  show('body EXPANDING (C1>C2)', s => s.ratio > 1);
  show('body contracting (C1<=C2)', s => s.ratio <= 1);
  console.log(`  -- body ratio C1/C2 buckets --`);
  show('ratio < 0.5  (much smaller)', s => s.ratio < 0.5);
  show('ratio 0.5-1.0 (smaller)', s => s.ratio >= 0.5 && s.ratio < 1.0);
  show('ratio 1.0-2.0 (bigger)', s => s.ratio >= 1.0 && s.ratio < 2.0);
  show('ratio >= 2.0 (much bigger)', s => s.ratio >= 2.0);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
