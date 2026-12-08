// K for every placed trade this $420-leg session. Match window by logged MA20 (BB mean) — distinctive.
// K = |loggedClose - loggedMA20| / sd(window). W/L derived from stake/streak progression in the log.
const { chromium } = require('playwright-core');
const T = [
  { id:2299, name:'USD/COP 14:23', dir:'LOWER',  close:3371.309, ma20:3384.763, stake:8.06,  res:'LOSS' },
  { id:2299, name:'USD/COP 14:30', dir:'LOWER',  close:3369.028, ma20:3380.750, stake:17.33, res:'WIN ' },
  { id:2452, name:'OpenAI 14:38',  dir:'HIGHER', close:1383.848, ma20:1380.675, stake:8.26,  res:'LOSS' },
  { id:2186, name:'USD/ARS 14:40', dir:'LOWER',  close:1464.755, ma20:1465.149, stake:17.76, res:'WIN ' },
  { id:2452, name:'OpenAI 14:47',  dir:'HIGHER', close:1385.152, ma20:1382.574, stake:8.45,  res:'LOSS' },
  { id:2452, name:'OpenAI 14:52',  dir:'LOWER',  close:1381.706, ma20:1383.593, stake:18.17, res:'LOSS' },
];
const N = 20;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  const ids = [...new Set(T.map(t=>t.id))]; let rn=0;
  for (const id of ids) { const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to: Math.floor(Date.now()/1000), count:600, only_closed:true } } });
    await new Promise(r => setTimeout(r, 150)); }
  await new Promise(r => setTimeout(r, 5000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  console.log(`\n=== $420-leg · K (σ-distance) for EVERY trade · K=|close-MA20|/sd, window matched by MA20 ===\n`);
  console.log(`  trade            dir     stake     result   K (σ-dist)   past band`);
  for (const tr of T) {
    const M = got[tr.id]; if (!M){ console.log(`  ${tr.name}: no candles`); continue; }
    let bestT=null, bestErr=1e9;
    for (const [t] of M) { const s=stats(M,t); if(!s) continue; const e=Math.abs(s.mean-tr.ma20); if(e<bestErr){bestErr=e;bestT=t;} }
    const s = stats(M,bestT);
    const K = Math.abs(tr.close - tr.ma20)/s.sd;
    const ico = tr.res.trim()==='WIN' ? '🟢' : '🔴';
    console.log(`  ${tr.name.padEnd(15)}  ${tr.dir.padEnd(6)}  $${String(tr.stake).padEnd(6)}  ${ico} ${tr.res}   ${K.toFixed(2)}σ       +${(K-1).toFixed(2)}σ   (mean-fit Δ=${bestErr.toFixed(4)})`);
  }
  console.log('');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
