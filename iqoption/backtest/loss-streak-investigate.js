// INVESTIGATE the 2026-06-20 5-loss streak ($425→$229). For each losing trade compute: band width, BB_EXPAND status
// (would the removed expand filter have blocked it?), how far the breakout cleared the 1σ band (σ-distance), and the
// result-candle move. Then a REGIME check: scan ALL 9 assets for run-3 breakouts in the streak window vs the whole day,
// to see if 10:10–10:25 UTC was a market-wide breakout-failure (chop) regime. Alignment: s.cur=from=t (=exp-120);
// band/run end at t; settle M.get(t+60).c vs strike M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, BB_K_EXHAUST = 3, RUN_MIN = 3, RUN_MAX = 3;
const U = (h, m) => Date.UTC(2026, 5, 20, h, m, 0) / 1000;
const LOSERS = [  // the 5 streak trades (t = exp-120)
  { n:'L1 USD/COP ↓', id:2299, t:U(10,12), dir:'LOWER',  stake:4.99 },
  { n:'L2 AUS200  ↑', id:2048, t:U(10,15), dir:'HIGHER', stake:10.74 },
  { n:'L3 USD/ARS ↓', id:2186, t:U(10,17), dir:'LOWER',  stake:23.12 },
  { n:'L4 XAUUSD  ↓', id:1857, t:U(10,19), dir:'LOWER',  stake:49.77 },
  { n:'L5 USD/MYR ↑', id:2432, t:U(10,21), dir:'HIGHER', stake:107.13 },
];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  let rn = 0;
  for (let blk = 0; blk < 6; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of IDS) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 130)); } }
  await new Promise(r => setTimeout(r, 5500));
  const band = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; const sd = Math.sqrt(v/N); return { mean, sd, upper:mean+K*sd, lower:mean-K*sd, bw:(2*K*sd)/mean }; };
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; const col = cd.c > cd.o ? 'GREEN' : cd.c < cd.o ? 'RED' : 'DOJI'; if (col === want) r++; else break; } return r; };

  console.log(`\n=== THE 5 LOSERS — per-trade features ===`);
  console.log(`  trade          bandWidth   expand?   σ-beyond-band   run   result   nextMove`);
  for (const e of LOSERS) {
    const M = got[e.id]; const bnd = band(M, e.t); const b3 = band(M, e.t - 180);
    const cd = M.get(e.t), nxt = M.get(e.t + 60);
    const expand = (bnd && b3) ? (bnd.bw > b3.bw) : null;
    const sigBeyond = bnd ? (e.dir === 'HIGHER' ? (cd.c - bnd.upper)/bnd.sd : (bnd.lower - cd.c)/bnd.sd) : null;
    const run = bnd ? runLen(M, e.t, e.dir === 'HIGHER' ? 'GREEN' : 'RED') : null;
    const win = (cd && nxt) ? ((e.dir === 'HIGHER') === (nxt.c > cd.c)) : null;
    const move = (cd && nxt) ? ((nxt.c - cd.c)/bnd.sd) : null;  // result-candle move in σ (signed)
    const f = (x,d=4)=> x==null?' -- ':x.toFixed(d);
    console.log(`  ${e.n.padEnd(13)} ${(f(bnd&&bnd.bw*100,3)+'%').padEnd(10)}  ${(expand==null?'?':expand?'EXPAND':'contract').padEnd(8)}  ${f(sigBeyond,2).padStart(6)}σ        ${run}   ${win==null?'?':win?'WIN':'LOSS'}    ${move>=0?'+':''}${f(move,2)}σ`);
  }

  // REGIME: all run-3 breakouts (any asset) by time window — WR in the streak window vs the day
  function scanWin(a, z) {
    const out = [];
    for (const id of IDS) { const M = got[id]; if (!M) continue;
      for (let t = a; t <= z; t += 60) {
        const cd = M.get(t); const bnd = band(M, t); if (!cd || !bnd) continue;
        const dir = cd.c > bnd.upper ? 'HIGHER' : cd.c < bnd.lower ? 'LOWER' : null; if (!dir) continue;
        const upE = bnd.mean + BB_K_EXHAUST*bnd.sd, loE = bnd.mean - BB_K_EXHAUST*bnd.sd;
        if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) continue;
        const run = runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED'); if (run < RUN_MIN || run > RUN_MAX) continue;
        const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;
        out.push((dir === 'HIGHER') === (nxt.c > cd.c));
      }
    }
    return out;
  }
  const wr = a => a.length ? (100*a.filter(Boolean).length/a.length).toFixed(1)+'%' : '-';
  const streak = scanWin(U(10,8), U(10,24));      // the ~16-min streak window
  const dayAll = scanWin(U(0,0), U(11,0));         // the day up to now
  const before = scanWin(U(8,0), U(10,7));         // a couple hours before the streak
  console.log(`\n=== REGIME CHECK — run-3 breakout WR across ALL 9 assets (market-wide, not just traded) ===`);
  console.log(`  streak window 10:08–10:24 UTC : ${wr(streak)}  (n=${streak.length})   ← where the 5 losses happened`);
  console.log(`  2h before     08:00–10:07 UTC : ${wr(before)}  (n=${before.length})`);
  console.log(`  whole day     00:00–11:00 UTC : ${wr(dayAll)}  (n=${dayAll.length})`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
