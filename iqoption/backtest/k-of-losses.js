// Match each loss to its signal candle by the EXACT close price from the SIGNAL log line, then compute σ-distance.
const { chromium } = require('playwright-core');
const TRADES = [
  { id:2299, name:'USD/COP 14:23', dir:'LOWER',  close:3371.309, note:'LOSS (recovered)' },
  { id:2452, name:'OpenAI 14:38',  dir:'HIGHER', close:1383.848, note:'OpenAI LOSS #1 (recovered)' },
  { id:2452, name:'OpenAI 14:47',  dir:'HIGHER', close:1385.152, note:'OpenAI LOSS #2 (streak start)' },
  { id:2452, name:'OpenAI 14:52',  dir:'LOWER',  close:1381.706, note:'OpenAI LOSS #3 (streak=2)' },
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
  const ids = [...new Set(TRADES.map(t=>t.id))]; let rn=0;
  for (const id of ids) { const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to: Math.floor(Date.now()/1000), count:600, only_closed:true } } });
    await new Promise(r => setTimeout(r, 150)); }
  await new Promise(r => setTimeout(r, 5000));
  const stats = (M, t) => { const cl = []; for (let k = 0; k < N; k++) { const cd = M.get(t - k*60); if (!cd) return null; cl.push(cd.c); } const mean = cl.reduce((a,b)=>a+b,0)/N; let v=0; for (const x of cl) v += (x-mean)**2; return { mean, sd: Math.sqrt(v/N) }; };
  console.log(`\n=== σ-distance (K) at entry · matched by exact SIGNAL close · band floor 1σ, exhaust 3σ ===\n`);
  console.log(`  trade            dir     K (σ-dist)   past band   note`);
  for (const tr of TRADES) {
    const M = got[tr.id]; if (!M) { console.log(`  ${tr.name} — no candles`); continue; }
    // find the candle whose close matches the logged SIGNAL close
    let bestT=null, bestErr=1e9;
    for (const [t,cd] of M) { const e=Math.abs(cd.c-tr.close); if (e<bestErr){bestErr=e;bestT=t;} }
    const s = stats(M, bestT); const cd = M.get(bestT);
    if (!s||s.sd<=0){ console.log(`  ${tr.name}: no stats`); continue; }
    const D = Math.abs(cd.c - s.mean)/s.sd;
    const tag = D<1 ? '  ⚠below floor' : '';
    console.log(`  ${tr.name.padEnd(15)}  ${tr.dir.padEnd(6)}  ${D.toFixed(2)}σ       +${(D-1).toFixed(2)}σ     ${tr.note}${tag} (Δclose=${bestErr.toFixed(4)})`);
  }
  console.log('');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
