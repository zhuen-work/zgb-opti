// BACKFILL — PREVIOUS 2 SESSIONS (2026-06-19) under BB_EXPAND OFF vs the live ON.
// expand OFF removes the "band width must be rising vs 3 candles ago" gate → a SUPERSET of signals, so this is a
// signal scan (all 9 charted assets), each session keeping its OWN run gate (B=run 2-2, C=run 3-3) and only toggling
// expand. Pooled signal-level WR (not a martingale re-ladder). Alignment validated per session vs the actual entries.
// s.cur = candle from=t; band/run end at t; option settles M.get(t+60).c vs strike M.get(t).c.  (actual trade: t = exp-120.)
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, BB_MIN_WIDTH = 0.0003, BB_K_EXHAUST = 3;
const U = (h, m) => Date.UTC(2026, 5, 19, h, m, 0) / 1000;
const SESSIONS = [
  { name:'B  run 2-2  ($304.07→$249.05)', winStart:U(14,0), winEnd:U(15,4), runMin:2, runMax:2, real:'3W/6L  -$54.99 (ended manually mid-streak-4)', actual:[
      {id:2188,t:U(14,19),dir:'LOWER',act:'LOSS'},{id:2452,t:U(14,22),dir:'LOWER',act:'WIN'},{id:2045,t:U(14,25),dir:'HIGHER',act:'WIN'},
      {id:1857,t:U(14,27),dir:'HIGHER',act:'LOSS'},{id:2299,t:U(14,29),dir:'HIGHER',act:'WIN'},{id:2045,t:U(14,34),dir:'HIGHER',act:'LOSS'},
      {id:2188,t:U(14,40),dir:'LOWER',act:'LOSS'},{id:2432,t:U(14,46),dir:'LOWER',act:'LOSS'},{id:2299,t:U(14,50),dir:'LOWER',act:'LOSS'} ] },
  { name:'C  run 3-3  ($249.05→$261.95)', winStart:U(15,44), winEnd:U(16,24), runMin:3, runMax:3, real:'3W/6L  +$12.90 (recovered from streak-4)', actual:[
      {id:2452,t:U(15,47),dir:'HIGHER',act:'WIN'},{id:2452,t:U(15,52),dir:'HIGHER',act:'LOSS'},{id:1857,t:U(15,55),dir:'HIGHER',act:'LOSS'},
      {id:1857,t:U(16,0),dir:'HIGHER',act:'WIN'},{id:2048,t:U(16,2),dir:'HIGHER',act:'LOSS'},{id:2432,t:U(16,6),dir:'HIGHER',act:'LOSS'},
      {id:2048,t:U(16,8),dir:'HIGHER',act:'LOSS'},{id:2188,t:U(16,14),dir:'LOWER',act:'LOSS'},{id:2452,t:U(16,20),dir:'LOWER',act:'WIN'} ] },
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
  for (let blk = 0; blk < 3; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of IDS) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 160)); } }
  await new Promise(r => setTimeout(r, 5000));
  const band = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; const sd = Math.sqrt(v/N); return { mean, sd, upper:mean+K*sd, lower:mean-K*sd, bw:(2*K*sd)/mean }; };
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; const col = cd.c > cd.o ? 'GREEN' : cd.c < cd.o ? 'RED' : 'DOJI'; if (col === want) r++; else break; } return r; };
  const wr = a => a.length ? (100*a.filter(e=>e.win).length/a.length) : 0;
  const hm = t => new Date(t*1000).toISOString().slice(11,16);

  function scan(S, expandOn) {
    const out = [];
    for (const id of IDS) { const M = got[id]; if (!M) continue;
      for (let t = S.winStart; t <= S.winEnd; t += 60) {
        const cd = M.get(t); if (!cd) continue;
        const bnd = band(M, t); if (!bnd) continue;
        if ((K * bnd.sd) / bnd.mean < BB_MIN_WIDTH) continue;
        const dir = cd.c > bnd.upper ? 'HIGHER' : cd.c < bnd.lower ? 'LOWER' : null; if (!dir) continue;
        const upE = bnd.mean + BB_K_EXHAUST*bnd.sd, loE = bnd.mean - BB_K_EXHAUST*bnd.sd;
        if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) continue;
        const want = dir === 'HIGHER' ? 'GREEN' : 'RED', r = runLen(M, t, want);
        if (r < S.runMin || r > S.runMax) continue;
        if (expandOn) { const b3 = band(M, t - 180); if (b3 && !(bnd.bw > b3.bw)) continue; }
        const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;
        out.push({ id, t, dir, win:(dir === 'HIGHER') === (nxt.c > cd.c) });
      }
    }
    return out.sort((a,b)=>a.t-b.t);
  }

  for (const S of SESSIONS) {
    const on = scan(S, true), off = scan(S, false);
    console.log(`\n${'='.repeat(72)}\n=== SESSION ${S.name} ===`);
    // validation: actual entries appear in the expand-ON (live) scan with matching result
    let ok = 0; for (const a of S.actual) { const m = on.find(e => e.id === a.id && e.t === a.t && e.dir === a.dir); if (m && (m.win?'WIN':'LOSS') === a.act) ok++; }
    console.log(`validation: ${ok}/${S.actual.length} actual entries reproduced by the expand-ON scan ${ok===S.actual.length?'✓':'✗ (caution)'}`);
    console.log(`actual session result: ${S.real}`);
    const extra = off.filter(o => !on.find(n => n.id===o.id && n.t===o.t && n.dir===o.dir));
    console.log(`  expand ON  (live):  ${String(on.length).padStart(2)} signals · ${on.filter(e=>e.win).length}W/${on.filter(e=>!e.win).length}L · WR ${wr(on).toFixed(1)}%`);
    console.log(`  expand OFF:         ${String(off.length).padStart(2)} signals · ${off.filter(e=>e.win).length}W/${off.filter(e=>!e.win).length}L · WR ${wr(off).toFixed(1)}%   (+${extra.length} new signals: ${wr(extra).toFixed(1)}% WR on the ${extra.length} that expand was blocking)`);
  }
  console.log(`\nbreakeven 53.2% · pooled signal WR, not a martingale re-ladder. "expand OFF" only ADDS signals (removes a gate) — judge by whether the added signals help or dilute WR.`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
