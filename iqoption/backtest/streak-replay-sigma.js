// REPLAY the 2026-06-20 loss streak WITH a σ≥0.50 distance gate. Faithful chronological martingale sim: start
// $425.06 flat (where the actual streak began), and each time the bot is flat, take the next run-3 breakout that
// ALSO clears the 1σ band by ≥0.50σ (current cfg: K=1, 3σ exhaust, expand off, min-width off). L6 ladder:
// base=roundCent(0.029375*floor(bal/2.5)), ×2.1525/loss, all-in@streak5, wipe@6. Win payout assumed 0.90 (note).
// Compare to ACTUAL (no σ-gate): 5 losses, $425.06→$229.31, killed flat at streak 5.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, BB_K_EXHAUST = 3, RUN_MIN = 3, RUN_MAX = 3, SIGMA_MIN = 0.50;
const PAYOUT = 0.90, MULT = 2.1525, UNIT = 0.029375, TIER = 2.5, MAXLS = 6;
const U = (h, m) => Date.UTC(2026, 5, 20, h, m, 0) / 1000;
const T0 = U(10, 12), TEND = U(10, 55);
const rc = x => Math.round(x*100)/100, fc = x => Math.floor(x*100)/100;
const baseStake = bal => rc(UNIT * Math.floor((bal||0)/TIER));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  let rn = 0;
  for (let blk = 0; blk < 5; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of IDS) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 130)); } }
  await new Promise(r => setTimeout(r, 5000));
  const band = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean <= 0) return null; let v=0; for (const x of cl) v += (x-mean)**2; const sd = Math.sqrt(v/N); return { mean, sd, upper:mean+K*sd, lower:mean-K*sd }; };
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; const col = cd.c > cd.o ? 'GREEN' : cd.c < cd.o ? 'RED' : 'DOJI'; if (col === want) r++; else break; } return r; };
  // qualifying signal at s.cur=t on asset id? return {dir, sig, win} or null
  const sigAt = (id, t) => { const M = got[id]; if (!M) return null; const cd = M.get(t); const bnd = band(M, t); if (!cd || !bnd || bnd.sd <= 0) return null;
    const dir = cd.c > bnd.upper ? 'HIGHER' : cd.c < bnd.lower ? 'LOWER' : null; if (!dir) return null;
    const upE = bnd.mean + BB_K_EXHAUST*bnd.sd, loE = bnd.mean - BB_K_EXHAUST*bnd.sd; if (dir === 'HIGHER' ? cd.c > upE : cd.c < loE) return null;
    if (runLen(M, t, dir === 'HIGHER' ? 'GREEN' : 'RED') !== 3) return null;
    const sig = dir === 'HIGHER' ? (cd.c - bnd.upper)/bnd.sd : (bnd.lower - cd.c)/bnd.sd; if (sig < SIGMA_MIN) return null;
    const nxt = M.get(t + 60); if (!nxt || nxt.c === cd.c) return null;
    return { dir, sig, win:(dir === 'HIGHER') === (nxt.c > cd.c) }; };

  // DIAGNOSTIC: confirm data + sigAt on the 5 known losers
  console.log(`candles loaded: ` + IDS.map(id => `${ASSETS[id]}=${got[id]?got[id].size:0}`).join(' '));
  for (const [id, t, nm] of [[2299,U(10,12),'L1'],[2048,U(10,15),'L2'],[2186,U(10,17),'L3'],[1857,U(10,19),'L4'],[2432,U(10,21),'L5']]) {
    const s = sigAt(id, t); console.log(`  ${nm} ${ASSETS[id]} @${new Date(t*1000).toISOString().slice(11,16)}: ${s?`dir=${s.dir} σ=${s.sig.toFixed(2)} ${s.win?'WIN':'LOSS'} → ${s.sig>=SIGMA_MIN?'PASS':'blocked'}`:'no-signal(check band/run/exhaust)'}`);
  }
  let bal = 425.06, ls = 0, stake = baseStake(bal), cursor = T0, maxLs = 0;
  const hm = t => new Date(t*1000).toISOString().slice(11,16);
  console.log(`\n=== STREAK REPLAY with σ≥0.50 gate (payout ${PAYOUT}) · start $425.06 ===\n`);
  console.log(`  time   asset      dir    σ     stake     result   bal      streak`);
  let n = 0;
  while (cursor <= TEND && ls < MAXLS) {
    let hit = null, ht = null, hid = null;
    for (let t = cursor; t <= TEND && !hit; t += 60) for (const id of IDS) { const s = sigAt(id, t); if (s) { hit = s; ht = t; hid = id; break; } }
    if (!hit) break;
    n++;
    if (hit.win) { bal = rc(bal + stake * PAYOUT); }
    else { bal = rc(bal - stake); }
    const res = hit.win ? 'WIN ' : 'LOSS';
    console.log(`  ${hm(ht)}  ${ASSETS[hid].padEnd(8)}  ${hit.dir.padEnd(6)} ${hit.sig.toFixed(2)}  $${stake.toFixed(2).padStart(7)}  ${res}   $${bal.toFixed(2).padStart(7)}  ${hit.win?0:ls+1}`);
    if (hit.win) { ls = 0; stake = baseStake(bal); }
    else { ls++; maxLs = Math.max(maxLs, ls); stake = (ls >= MAXLS-1) ? fc(bal) : rc(stake * MULT); if (ls >= MAXLS) { console.log(`  >>> WIPE at streak ${ls}`); break; } }
    cursor = ht + 120;
  }
  console.log(`\n  REPLAY (σ≥0.50): ${n} trades · final bal $${bal.toFixed(2)} · max streak ${maxLs}`);
  console.log(`  ACTUAL (no gate): 5 trades · $425.06 → $229.31 · streak 5 (killed flat before all-in)`);
  console.log(`\n  NOTE: one path, substitute trades are real market outcomes; payout fixed at ${PAYOUT}. Illustrative, n=1.`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
