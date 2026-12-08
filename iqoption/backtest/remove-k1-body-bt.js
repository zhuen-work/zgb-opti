// MULTI-DAY BACKTEST — add the BODY filter (breakout body 1.0–2.0× the prior candle), then test REMOVING the K=1
// breakout band. 9 assets, run 3-3. Configs:
//   A current (band): close beyond 1σ + σ≥0.5 (D∈[1.5,2.5)) + run3 + dir from band               [baseline]
//   B current + body[1,2]:  A AND breakout-body/prior-body in [1.0, 2.0]
//   C remove-K1 + body[1,2]: run3 only (dir = run colour) + body[1,2]  — NO band/σ/exhaust
//   D remove-K1, run3 only:  run3 only (dir = run colour)              [context]
// body = |close-open|. settle M.get(t+60).c vs strike M.get(t).c. breakeven 53.2%. IS=first 60% / OOS=last 40%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1, SIGMA_MIN = 0.5, K_EXHAUST = 2.5, BR_LO = 1.0, BR_HI = 2.0;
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
  const colour = cd => cd.c > cd.o ? 'G' : cd.c < cd.o ? 'R' : 'D';
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; if (colour(cd) === want) r++; else break; } return r; };

  let tMin = Infinity, tMax = -Infinity;
  for (const id of IDS) { const M = got[id]; if (!M) continue; for (const f of M.keys()) { if (f < tMin) tMin = f; if (f > tMax) tMax = f; } }
  const split = tMin + (tMax - tMin) * 0.6; const days = ((tMax - tMin) / 86400).toFixed(1);

  const A=[],B=[],C=[],D=[],E=[],F=[];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    for (const t of [...M.keys()].sort((a,b)=>a-b)) {
      const cd = M.get(t), c2 = M.get(t-60), nxt = M.get(t+60); const s = stats(M, t);
      if (!cd || !c2 || !nxt || !s || s.sd <= 0 || nxt.c === cd.c) continue;
      // run direction (exactly 3 same colour ending at t)
      const gRun = runLen(M,t,'G'), rRun = runLen(M,t,'R');
      const runDir = gRun===3 ? 'HIGHER' : rRun===3 ? 'LOWER' : null;
      const body1 = Math.abs(cd.c-cd.o), body2 = Math.abs(c2.c-c2.o);
      const br = body2>0 ? body1/body2 : (body1>0?99:1);
      const bodyOK = br>=BR_LO && br<BR_HI;
      // band direction + σ window
      const D_ = Math.abs(cd.c-s.mean)/s.sd;
      const bandDir = cd.c>s.mean+K*s.sd ? 'HIGHER' : cd.c<s.mean-K*s.sd ? 'LOWER' : null;
      const bandDirOK = bandDir!=null && D_-1>=SIGMA_MIN && D_<K_EXHAUST;        // band+σ+exhaust, NO run match
      const bandOK = bandDirOK && runDir===bandDir;                              // + run must match band dir
      const winBy = dir => (dir==='HIGHER')===(nxt.c>cd.c);
      if (bandOK) { A.push({t,win:winBy(bandDir)}); if (bodyOK) B.push({t,win:winBy(bandDir)}); }
      if (runDir) { D.push({t,win:winBy(runDir)}); if (bodyOK) C.push({t,win:winBy(runDir)}); }
      if (bandDirOK) { F.push({t,win:winBy(bandDir)}); if (bodyOK) E.push({t,win:winBy(bandDir)}); }   // K1 back, NO run
    }
  }
  const agg = arr => { const w = a => [a.filter(s=>s.win).length, a.length]; return { is:w(arr.filter(s=>s.t<split)), oos:w(arr.filter(s=>s.t>=split)), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';
  console.log(`\n=== add body[1-2×], then remove K=1 band · ${days} days · run 3-3 · breakeven 53.2% ===\n`);
  console.log(`  config                                  IS WR (n)          OOS WR (n)         ALL WR (n)`);
  const row = (lab,arr)=>{const a=agg(arr); console.log(`  ${lab.padEnd(38)} ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(4)})  ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(4)})  ${pc(a.all).padStart(6)}±${ci(a.all)} (${a.all[1]})`);};
  row('A  current (band+σ+exh+run3)', A);
  row('B  current + body[1-2x]', B);
  row('C  REMOVE-K1: run3 + body[1-2x]', C);
  row('D  REMOVE-K1: run3 only', D);
  row('E  REMOVE-RUN: band+σ+exh + body[1-2x]', E);
  row('F  REMOVE-RUN: band+σ+exh only', F);
  const dd = days;
  console.log(`\n  signals/day:  A ${(A.length/dd).toFixed(0)}  B ${(B.length/dd).toFixed(0)}  C ${(C.length/dd).toFixed(0)}  D ${(D.length/dd).toFixed(0)}  E ${(E.length/dd).toFixed(0)}  F ${(F.length/dd).toFixed(0)}`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
