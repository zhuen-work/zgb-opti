// Was the WIPE window a market-wide cold regime? Find the 5 loss candles (by MA20), bound the window,
// then list ALL qualifying breakouts (K>=1.5, exhaust 3, run3, body>=1.0) across 9 assets in that window + their W/L.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const IDS = Object.keys(ASSETS).map(Number);
const N = 20, FLOOR = 1.0, K_EXHAUST = 3.0, BODY_MIN = 1.0;
// the 5 loss signal candles, identified by MA20 (to locate the window)
const LOSSMA = [ {id:2434,ma:26307.177},{id:2045,ma:8505.519},{id:2186,ma:1464.644},{id:2452,ma:1366.715},{id:2434,ma:26309.685} ];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  let rn = 0;
  for (let blk = 0; blk < 2; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of IDS) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 110)); } }
  await new Promise(r => setTimeout(r, 6000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; if (mean<=0) return null; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  const colour = cd => cd.c > cd.o ? 'G' : cd.c < cd.o ? 'R' : 'D';
  const runLen = (M, t, want) => { let r = 0; for (let k = 0; ; k++) { const cd = M.get(t - k*60); if (!cd) break; if (colour(cd) === want) r++; else break; } return r; };
  // locate the 5 loss candle times
  const lossT = LOSSMA.map(L => { const M=got[L.id]; let bt=null,be=1e9; for(const[t]of M){const s=stats(M,t);if(!s)continue;const e=Math.abs(s.mean-L.ma);if(e<be){be=e;bt=t;}} return bt; }).filter(Boolean).sort((a,b)=>a-b);
  const lo = lossT[0]-360, hi = lossT[lossT.length-1]+360;
  const fmt = u => new Date(u*1000).toISOString().slice(11,16);
  console.log(`\n=== WIPE WINDOW regime check · ${fmt(lo)}–${fmt(hi)} UTC · ALL breakouts K>=1.5, exhaust 3, run3, body>=1 ===\n`);
  const rows = [];
  for (const id of IDS) { const M = got[id]; if (!M) continue;
    for (const t of [...M.keys()].sort((a,b)=>a-b)) {
      if (t < lo || t > hi) continue;
      const cd=M.get(t), c2=M.get(t-60), nxt=M.get(t+60); const s=stats(M,t);
      if (!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c) continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean?'HIGHER':'LOWER';
      if (D<FLOOR||D>=K_EXHAUST) continue;
      const want=dir==='HIGHER'?'G':'R'; if (runLen(M,t,want)!==3) continue;
      const b1=Math.abs(cd.c-cd.o),b2=Math.abs(c2.c-c2.o); const ratio=b2>0?b1/b2:(b1>0?99:1);
      if (ratio<BODY_MIN) continue;
      const win=(dir==='HIGHER')===(nxt.c>cd.c);
      rows.push({t,name:ASSETS[id],dir,D,win});
    }
  }
  rows.sort((a,b)=>a.t-b.t);
  for (const r of rows) console.log(`  ${fmt(r.t)}  ${r.name.padEnd(7)} ${r.dir.padEnd(6)} ${r.D.toFixed(2)}σ  ${r.win?'🟢 WIN':'🔴 LOSS'}`);
  const w=rows.filter(r=>r.win).length, n=rows.length;
  console.log(`\n  WINDOW WR (all assets, K>=1.5): ${n?(100*w/n).toFixed(0):'-'}%  (${w}W/${n-w}L · ${n} breakouts)`);
  console.log(`  → if this is far below 50%, a higher floor just picks DIFFERENT losers in the same cold window.\n`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
