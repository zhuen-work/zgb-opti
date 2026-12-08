// BACKFILL — PREVIOUS SESSION (2026-06-19, $304.07→$249.05) under BB_RUN 3-3 instead of the live 2-2.
// run 2-2 and run 3-3 fire on DIFFERENT candles, so this is a SIGNAL SCAN over the session window (all 9 charted
// assets), applying the full bb-breakout entry rule (BB(20,K=1) breakout + min-width + 3σ-exhaust + run gate + expand)
// to every candle as s.cur. NOT one-at-a-time/martingale — it's a pooled signal-level WR comparison.
// Alignment (validated by settlement): s.cur is the candle from=t; band/run END at t; the option settles M.get(t+60).c
// vs strike M.get(t).c. (For an actual trade with iid expiry `exp`, t = exp-120.)
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, BB_MIN_WIDTH = 0.0003, BB_K_EXHAUST = 3;
const U = (h, m) => Date.UTC(2026, 5, 19, h, m, 0) / 1000;
const WIN_START = U(14, 0), WIN_END = U(15, 4);   // session was live ~22:00→23:04 MYT
// actual run-2-2 entries (s.cur t = exp-120) for the validation check
const ACTUAL = [
  { id:2188, t:U(14,19), dir:'LOWER',  act:'LOSS' }, { id:2452, t:U(14,22), dir:'LOWER',  act:'WIN'  },
  { id:2045, t:U(14,25), dir:'HIGHER', act:'WIN'  }, { id:1857, t:U(14,27), dir:'HIGHER', act:'LOSS' },
  { id:2299, t:U(14,29), dir:'HIGHER', act:'WIN'  }, { id:2045, t:U(14,34), dir:'HIGHER', act:'LOSS' },
  { id:2188, t:U(14,40), dir:'LOWER',  act:'LOSS' }, { id:2432, t:U(14,46), dir:'LOWER',  act:'LOSS' },
  { id:2299, t:U(14,50), dir:'LOWER',  act:'LOSS' },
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

  // scan every candle in [WIN_START,WIN_END] as s.cur, apply the rule for a given run window
  function scan(runMin, runMax) {
    const out = [];
    for (const id of IDS) { const M = got[id]; if (!M) continue;
      for (let t = WIN_START; t <= WIN_END; t += 60) {
        const cd = M.get(t); if (!cd) continue;
        const bnd = band(M, t); if (!bnd) continue;
        if ((K * bnd.sd) / bnd.mean < BB_MIN_WIDTH) continue;        // min-width
        const dir = cd.c > bnd.upper ? 'HIGHER' : cd.c < bnd.lower ? 'LOWER' : null; if (!dir) continue;   // breakout
        const upE = bnd.mean + BB_K_EXHAUST*bnd.sd, loE = bnd.mean - BB_K_EXHAUST*bnd.sd;
        if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) continue;     // exhaustion (>3σ)
        const want = dir === 'HIGHER' ? 'GREEN' : 'RED', r = runLen(M, t, want);
        if (r < runMin || r > runMax) continue;                      // run gate
        const b3 = band(M, t - 180); if (b3 && !(bnd.bw > b3.bw)) continue;   // expand vs 3-ago
        const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) continue;       // settlement candle
        const win = (dir === 'HIGHER') === (nxt.c > cd.c);
        out.push({ id, t, dir, run:r, win });
      }
    }
    return out.sort((a,b)=>a.t-b.t);
  }
  const wr = a => a.length ? (100*a.filter(e=>e.win).length/a.length) : 0;
  const hm = t => new Date(t*1000).toISOString().slice(11,16);

  const s2 = scan(2,2), s3 = scan(3,3);

  // VALIDATION: each actual run-2 entry should appear in the s2 scan with matching dir + result
  console.log(`\n=== VALIDATION: do the 9 actual entries show up in the run-2-2 scan? ===`);
  let ok = 0;
  for (const a of ACTUAL) { const m = s2.find(e => e.id === a.id && e.t === a.t && e.dir === a.dir);
    const res = m ? (m.win ? 'WIN' : 'LOSS') : '—';
    const match = m && res === a.act ? '✓' : '✗';
    if (m && res === a.act) ok++;
    console.log(`  ${ASSETS[a.id].padEnd(8)} ${hm(a.t)} ${a.dir.padEnd(6)} actual ${a.act.padEnd(4)} scan ${res.padEnd(4)} ${match}`);
  }
  console.log(`  → ${ok}/9 reproduced ${ok===9?'✓ (scan is faithful)':'✗ (scan alignment suspect — interpret run-3 with caution)'}`);

  const show = (lab, a) => { console.log(`\n=== ${lab}: ${a.length} signals · ${a.filter(e=>e.win).length}W/${a.filter(e=>!e.win).length}L · WR ${wr(a).toFixed(1)}% (breakeven 53.2%) ===`);
    for (const e of a) console.log(`  ${hm(e.t)} ${ASSETS[e.id].padEnd(8)} ${e.dir.padEnd(6)} run${e.run}  ${e.win?'WIN':'LOSS'}`); };
  show('RUN 2-2 (LIVE) — all signals in window', s2);
  show('RUN 3-3 (backfill) — all signals in window', s3);

  console.log(`\n=== COMPARE (signal-level, ${hm(WIN_START)}–${hm(WIN_END)} UTC, 9 assets) ===`);
  console.log(`  run 2-2 (live rule):  ${String(s2.length).padStart(2)} signals · WR ${wr(s2).toFixed(1)}%   [actual session took 9 of these one-at-a-time → 3W/6L, $304.07→$249.05]`);
  console.log(`  run 3-3 (backfill):   ${String(s3.length).padStart(2)} signals · WR ${wr(s3).toFixed(1)}%`);
  console.log(`  NOTE: pooled signal WR, not a martingale re-ladder — fewer/more signals also changes wipe exposure & which legs land in the danger ladder.`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
