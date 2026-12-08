// Body ratio for the earlier K=1-leg LOSS trades. Match signal candle by logged MA20 (BB mean), then
// body ratio = |close-open|(signal) / |close-open|(prior candle). Gate was BODY_RATIO_MIN=1.0 (signal body >= prior body).
const { chromium } = require('playwright-core');
const L = [
  { id:2299, name:'USD/COP 14:23', dir:'LOWER',  close:3371.309, ma20:3384.763, K:'2.72σ' },
  { id:2452, name:'OpenAI 14:38',  dir:'HIGHER', close:1383.848, ma20:1380.675, K:'2.35σ' },
  { id:2452, name:'OpenAI 14:47',  dir:'HIGHER', close:1385.152, ma20:1382.574, K:'1.07σ' },
  { id:2452, name:'OpenAI 14:52',  dir:'LOWER',  close:1381.706, ma20:1383.593, K:'1.13σ' },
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
  const ids = [...new Set(L.map(t=>t.id))]; let rn=0;
  for (const id of ids) { const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to: Math.floor(Date.now()/1000), count:700, only_closed:true } } });
    await new Promise(r => setTimeout(r, 150)); }
  await new Promise(r => setTimeout(r, 5000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  console.log(`\n=== earlier K=1-leg LOSSES · candle body ratio (signal body / prior body) · gate was >=1.0 ===\n`);
  console.log(`  trade            dir     K        body(sig)   body(prior)   RATIO    margin over 1.0`);
  for (const tr of L) {
    const M = got[tr.id]; if (!M){ console.log(`  ${tr.name}: no candles`); continue; }
    let bestT=null, bestErr=1e9;
    for (const [t] of M) { const s=stats(M,t); if(!s) continue; const e=Math.abs(s.mean-tr.ma20); if(e<bestErr){bestErr=e;bestT=t;} }
    const sig = M.get(bestT), prev = M.get(bestT-60);
    if (!sig || !prev) { console.log(`  ${tr.name}: missing candle (fit Δ=${bestErr.toFixed(4)})`); continue; }
    const bSig = Math.abs(sig.c - sig.o), bPrev = Math.abs(prev.c - prev.o);
    const ratio = bPrev>0 ? bSig/bPrev : 99;
    const margin = ratio>=1 ? `+${(ratio-1).toFixed(2)}` : `${(ratio-1).toFixed(2)} ⚠below gate`;
    console.log(`  ${tr.name.padEnd(15)}  ${tr.dir.padEnd(6)}  ${tr.K.padEnd(6)}   ${bSig.toFixed(4).padStart(9)}   ${bPrev.toFixed(4).padStart(9)}    ${ratio.toFixed(2)}x    ${margin}  (fitΔ=${bestErr.toFixed(4)})`);
  }
  console.log('');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
