// The WIPE session's 5 streak losses ($418.66 -> $0, K=1.25 floor). Match signal candle by logged MA20,
// then K = |close-MA20|/sd  and  body ratio = |c-o|(signal) / |c-o|(prior). Gates: BB_K=1.25 floor, exhaust 3, body>=1.0.
const { chromium } = require('playwright-core');
const L = [
  { id:2434, name:'USD/VND', dir:'LOWER',  close:26306.395, ma20:26307.177, stake:10.69 },
  { id:2045, name:'FR40',    dir:'HIGHER', close:8527.278,  ma20:8505.519,  stake:22.98 },
  { id:2186, name:'USD/ARS', dir:'HIGHER', close:1464.836,  ma20:1464.644,  stake:49.41 },
  { id:2452, name:'OpenAI',  dir:'LOWER',  close:1364.778,  ma20:1366.715,  stake:106.23 },
  { id:2434, name:'USD/VND', dir:'HIGHER', close:26313.225, ma20:26309.685, stake:229.35 },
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
  console.log(`\n=== WIPE session · 5 STREAK LOSSES · K=1.25 floor, exhaust 3, body>=1.0 ===\n`);
  console.log(`  #  asset    dir     stake     K (σ-dist)   body ratio   fitΔ`);
  let i=0;
  for (const tr of L) { i++;
    const M = got[tr.id]; if (!M){ console.log(`  ${i}  ${tr.name}: no candles`); continue; }
    let bestT=null, bestErr=1e9;
    for (const [t] of M) { const s=stats(M,t); if(!s) continue; const e=Math.abs(s.mean-tr.ma20); if(e<bestErr){bestErr=e;bestT=t;} }
    const s = stats(M,bestT), sig = M.get(bestT), prev = M.get(bestT-60);
    const K = Math.abs(tr.close - tr.ma20)/s.sd;
    const bSig = Math.abs(sig.c-sig.o), bPrev = prev?Math.abs(prev.c-prev.o):0;
    const ratio = bPrev>0 ? bSig/bPrev : 99;
    const kflag = K<1.25 ? ' ⚠<1.25' : '';
    console.log(`  ${i}  ${tr.name.padEnd(7)}  ${tr.dir.padEnd(6)}  $${String(tr.stake).padEnd(7)}  ${K.toFixed(2)}σ${kflag.padEnd(8)}   ${ratio.toFixed(2)}x        ${bestErr.toFixed(4)}`);
  }
  console.log('');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
