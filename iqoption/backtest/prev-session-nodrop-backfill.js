// BACKFILL — PREVIOUS SESSION ONLY (2026-06-19, start bal $304.07 → $249.05, 9 trades, 3W/6L, ended on a 4-loss streak).
// Apply BB_NO_DROP (skip a breakout if band width is DROPPING vs the previous candle) to the session's actual entries
// and compare. Mirrors the live autotrader rule (src/autotrader.js): bwNow = BB(20) width over the last 20 closed
// candles ending at exp-60 (the signal/last-closed candle); bw1 = width over the 20 ending at exp-120 (previous candle).
// SKIP if bwNow < bw1. K cancels in the width ratio so it is K-independent; uses N=20 like live.
// Also re-derives each entry's WIN/LOSS from the candles (close@exp vs close@exp-60) to VALIDATE candle alignment.
const { chromium } = require('playwright-core');
const ASSETS = { 2188:'USD/DOP', 2452:'OpenAI', 2045:'FR40', 1857:'XAUUSD', 2299:'USD/COP', 2432:'USD/MYR' };
const N = 20, K = 1;
const U = (h, m) => Date.UTC(2026, 5, 19, h, m, 0) / 1000;   // month is 0-based → 5 = June
const E = [
  { t:'#1 USD/DOP ↓', id:2188, exp:U(14,21), dir:'LOWER',  act:'LOSS' },
  { t:'#2 OpenAI  ↓', id:2452, exp:U(14,24), dir:'LOWER',  act:'WIN'  },
  { t:'#3 FR40    ↑', id:2045, exp:U(14,27), dir:'HIGHER', act:'WIN'  },
  { t:'#4 XAUUSD  ↑', id:1857, exp:U(14,29), dir:'HIGHER', act:'LOSS' },
  { t:'#5 USD/COP ↑', id:2299, exp:U(14,31), dir:'HIGHER', act:'WIN'  },
  { t:'#6 FR40    ↑', id:2045, exp:U(14,36), dir:'HIGHER', act:'LOSS' },  // ← start of terminal 4-loss streak
  { t:'#7 USD/DOP ↓', id:2188, exp:U(14,42), dir:'LOWER',  act:'LOSS' },
  { t:'#8 USD/MYR ↓', id:2432, exp:U(14,48), dir:'LOWER',  act:'LOSS' },
  { t:'#9 USD/COP ↓', id:2299, exp:U(14,52), dir:'LOWER',  act:'LOSS' },
];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, c.close); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  const ids = [...new Set(E.map(e => e.id))]; let rn = 0;
  for (let blk = 0; blk < 3; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of ids) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 180)); } }
  await new Promise(r => setTimeout(r, 4500));
  // band width over the 20 closes ENDING at time t (t, t-60, ... t-19*60)
  const bwAt = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const v = M && M.get(t - k*60); if (v == null) return null; cl.push(v); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; return (2*K*Math.sqrt(v/N))/mean; };

  console.log(`\n=== PREV SESSION (2026-06-19, $304.07 → $249.05) under BB_NO_DROP ===`);
  console.log(`SKIP a breakout if band width is dropping vs the previous candle (bwNow < bwPrev). N=20.\n`);
  console.log(`  entry            bwNow(last-closed) bwPrev(1-before)  filter   actual   recomputed`);
  const kept = []; let skLoss = 0, skWin = 0, mism = 0;
  // M is keyed by candle `from`, so M.get(f) = close of [f,f+60). At placement (~1s before exp) the last CLOSED
  // candle is [exp-120,exp-60) → its close = M.get(exp-120); the band ends there. Settle price = close of the option
  // candle [exp-60,exp) = M.get(exp-60); strike (entry) = close of the prior candle = M.get(exp-120).
  for (const e of E) {
    const M = got[e.id];
    const bwNow = bwAt(M, e.exp - 120), bwPrev = bwAt(M, e.exp - 180);
    let filt = '?'; if (bwNow != null && bwPrev != null) filt = bwNow < bwPrev ? 'SKIP' : 'keep';
    const strike = M && M.get(e.exp - 120), settle = M && M.get(e.exp - 60);
    let recalc = '?'; if (strike != null && settle != null && settle !== strike) recalc = ((e.dir === 'HIGHER') === (settle > strike)) ? 'WIN' : 'LOSS';
    const match = recalc === e.act ? '✓' : (recalc === '?' ? '·' : '✗MISMATCH'); if (recalc !== '?' && recalc !== e.act) mism++;
    const fp = x => x == null ? '   --   ' : (x*100).toFixed(4)+'%';
    console.log(`  ${e.t.padEnd(14)}  ${fp(bwNow).padEnd(13)}  ${fp(bwPrev).padEnd(15)}  ${filt.padEnd(6)}   ${e.act.padEnd(6)}  ${recalc.padEnd(5)} ${match}`);
    if (filt === 'SKIP') { if (e.act === 'WIN') skWin++; else skLoss++; } else kept.push(e);
  }
  // terminal streak analysis on the KEPT sequence
  const maxStreak = arr => { let m = 0, c = 0; for (const e of arr) { if (e.act === 'LOSS') { c++; m = Math.max(m, c); } else c = 0; } return m; };
  const tailStreak = arr => { let c = 0; for (let i = arr.length-1; i >= 0 && arr[i].act === 'LOSS'; i--) c++; return c; };
  console.log(`\n=== EFFECT ===`);
  console.log(`candle-alignment validation: ${mism === 0 ? 'ALL 9 recomputed results match the live log ✓ (alignment correct)' : mism+' MISMATCH(es) ✗ — alignment suspect, treat with caution'}`);
  console.log(`bbdrop SKIPS: ${skLoss} losing + ${skWin} winning entries  →  kept ${kept.length}/9 (${kept.filter(e=>e.act==='WIN').length}W/${kept.filter(e=>e.act==='LOSS').length}L)`);
  console.log(`actual kept-sequence: ${E.map(e=>e.act==='WIN'?'W':'L').join(' ')}`);
  console.log(`bbdrop kept-sequence: ${kept.map(e=>e.act==='WIN'?'W':'L').join(' ')}`);
  console.log(`max consecutive losses:  actual = ${maxStreak(E)}   ·   with bbdrop = ${maxStreak(kept)}`);
  console.log(`terminal loss streak:    actual = ${tailStreak(E)}   ·   with bbdrop = ${tailStreak(kept)}   (the session ended here, 2 from wipe)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
