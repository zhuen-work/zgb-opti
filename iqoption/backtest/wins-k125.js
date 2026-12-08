// All WINNING trades across the K=1.25 sessions. Match signal candle by logged MA20, then K=|close-MA20|/sd
// and body ratio = |c-o|(signal)/|c-o|(prior). Sessions: A $356->$399 (5W), B $399->$418 (2W).
const { chromium } = require('playwright-core');
const W = [
  { sess:'A', id:2434, name:'USD/VND', dir:'LOWER',  close:26304.681, ma20:26306.972, stake:9.09 },
  { sess:'A', id:1857, name:'XAUUSD',  dir:'LOWER',  close:4077.074,  ma20:4086.142,  stake:9.28 },
  { sess:'A', id:1857, name:'XAUUSD',  dir:'LOWER',  close:4071.026,  ma20:4082.731,  stake:9.54 },
  { sess:'A', id:2188, name:'USD/DOP', dir:'LOWER',  close:57.929,    ma20:58.041,    stake:9.73 },
  { sess:'A', id:2045, name:'FR40',    dir:'HIGHER', close:8552.064,  ma20:8490.219,  stake:21.33 },
  { sess:'B', id:1857, name:'XAUUSD',  dir:'LOWER',  close:4081.455,  ma20:4085.470,  stake:47.06 },
  { sess:'B', id:2432, name:'USD/MYR', dir:'LOWER',  close:3.909,     ma20:3.921,     stake:48.20 },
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
  const ids = [...new Set(W.map(t=>t.id))]; let rn=0;
  for (const id of ids) { const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to: Math.floor(Date.now()/1000), count:700, only_closed:true } } });
    await new Promise(r => setTimeout(r, 150)); }
  await new Promise(r => setTimeout(r, 5000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  console.log(`\n=== K=1.25 sessions · ALL WINNING TRADES · K=|close-MA20|/sd, body=sig/prior ===\n`);
  console.log(`  sess  asset    dir     stake     K (σ-dist)   body ratio   fitΔ`);
  let sumK=0, sumB=0, n=0;
  for (const tr of W) {
    const M = got[tr.id]; if (!M){ console.log(`  ${tr.sess}  ${tr.name}: no candles`); continue; }
    let bestT=null, bestErr=1e9;
    for (const [t] of M) { const s=stats(M,t); if(!s) continue; const e=Math.abs(s.mean-tr.ma20); if(e<bestErr){bestErr=e;bestT=t;} }
    const s = stats(M,bestT), sig = M.get(bestT), prev = M.get(bestT-60);
    const K = Math.abs(tr.close - tr.ma20)/s.sd;
    const bSig = Math.abs(sig.c-sig.o), bPrev = prev?Math.abs(prev.c-prev.o):0;
    const ratio = bPrev>0 ? bSig/bPrev : 99;
    sumK+=K; sumB+=ratio; n++;
    console.log(`  ${tr.sess}     ${tr.name.padEnd(7)}  ${tr.dir.padEnd(6)}  $${String(tr.stake).padEnd(7)}  ${K.toFixed(2)}σ        ${ratio.toFixed(2)}x        ${bestErr.toFixed(4)}`);
  }
  console.log(`\n  avg over ${n} wins:  K ${(sumK/n).toFixed(2)}σ · body ${(sumB/n).toFixed(2)}x\n`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
