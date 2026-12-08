// TODAY-ONLY backfill: K=1.25 floor, run 3-3, body>=1.0, 9 assets. Compare exhaust cap 3.0 vs 2.5.
// breakeven 53.2%. Alignment: signal candle from=t; settle M.get(t+60).c vs strike M.get(t).c. IS/OOS 60/40.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, K = 1.25, BODY_MIN = 1.0;
const EXHAUSTS = [3.0, 2.5];
const BLOCKS = 3;  // ~30h coverage, then filter to today (UTC)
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
      await new Promise(r => setTimeout(r, 110)); } }
  await new Promise(r => setTimeout(r, 7000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean<=0) return null; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  const colour = cd => cd.c > cd.o ? 'G' : cd.c < cd.o ? 'R' : 'D';
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; if (colour(cd) === want) r++; else break; } return r; };
  // today = since most recent UTC midnight
  const now = Math.floor(Date.now()/1000); const todayStart = now - (now % 86400);
  // build all run3 breakouts >= K floor, with D and body ratio, TODAY only
  const SIG = [];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    for (const t of [...M.keys()].sort((a,b)=>a-b)) {
      if (t < todayStart) continue;
      const cd = M.get(t), c2 = M.get(t-60), nxt = M.get(t+60); const s = stats(M, t);
      if (!cd || !c2 || !nxt || !s || s.sd <= 0 || nxt.c === cd.c) continue;
      const D = Math.abs(cd.c - s.mean) / s.sd;
      const dir = cd.c > s.mean + K*s.sd ? 'HIGHER' : cd.c < s.mean - K*s.sd ? 'LOWER' : null;
      if (!dir) continue;
      const want = dir === 'HIGHER' ? 'G' : 'R'; if (runLen(M,t,want) !== 3) continue;
      const b1 = Math.abs(cd.c-cd.o), b2 = Math.abs(c2.c-c2.o); const ratio = b2>0 ? b1/b2 : (b1>0?99:1);
      if (ratio < BODY_MIN) continue;
      SIG.push({ t, D, win:(dir==='HIGHER')===(nxt.c>cd.c) });
    }
  }
  let tMin=Infinity,tMax=-Infinity; for (const s of SIG){ if(s.t<tMin)tMin=s.t; if(s.t>tMax)tMax=s.t; }
  const hrs = SIG.length? ((tMax-tMin)/3600).toFixed(1) : '0';
  const split = tMin + (tMax - tMin) * 0.6;
  const agg = arr => { const w = a => [a.filter(s=>s.win).length, a.length]; return { is:w(arr.filter(s=>s.t<split)), oos:w(arr.filter(s=>s.t>=split)), all:w(arr) }; };
  const pc = ([w,n]) => n ? (100*w/n).toFixed(1)+'%' : '  -  ';
  const ci = ([w,n]) => n ? (1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1) : '0';
  console.log(`\n=== TODAY backfill · K=1.25 floor · run 3-3 · body>=1.0 · ${SIG.length} qualifying breakouts over ${hrs}h · breakeven 53.2% ===\n`);
  console.log(`  config              IS WR (n)          OOS WR (n)         ALL WR (n)`);
  for (const ke of EXHAUSTS) {
    const a = agg(SIG.filter(s => s.D < ke));
    console.log(`  K=1.25, exhaust ${ke}   ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(3)})  ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(3)})  ${pc(a.all).padStart(6)}±${ci(a.all)} (${a.all[1]})`);
  }
  // also show what the [2.5,3) slice alone does (the entries 3.0 keeps but 2.5 drops)
  const slice = agg(SIG.filter(s => s.D >= 2.5 && s.D < 3.0));
  console.log(`\n  the slice 2.5σ–3.0σ (kept by exhaust-3, dropped by exhaust-2.5):  ${pc(slice.all)} (${slice.all[1]} trades)`);
  console.log('');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
