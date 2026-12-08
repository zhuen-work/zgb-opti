// ANALYSIS — for the previous 2 L5 sessions (2026-06-20), compare the 2 candles BEFORE each entry: C1 = the
// breakout/signal candle (s.cur, at t=exp-120), C2 = the candle immediately before it (t-60). "size" = range (high-low).
// Classify each trade expanding (C1>C2) or contracting (C1<C2), then split by WIN vs LOSS. Also reports body sizes.
// Validates each trade's W/L from candles (settle M.get(t+60).c vs strike M.get(t).c) against the logged result.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const U = (h, m) => Date.UTC(2026, 5, 20, h, m, 0) / 1000;
const TR = [ // id, exp, dir, logged result
  ['S2',1857,U(11,33),'LOWER','W'],['S2',2452,U(11,36),'LOWER','W'],['S2',2299,U(11,40),'HIGHER','W'],
  ['S2',2048,U(11,44),'HIGHER','L'],['S2',2048,U(11,50),'HIGHER','L'],['S2',2452,U(11,57),'LOWER','L'],
  ['S3',2048,U(12,11),'HIGHER','W'],['S3',2045,U(12,13),'LOWER','W'],['S3',2188,U(12,16),'LOWER','L'],
  ['S3',2188,U(12,20),'LOWER','W'],['S3',2186,U(12,22),'LOWER','W'],['S3',2434,U(12,30),'HIGHER','L'],
  ['S3',2299,U(12,40),'LOWER','L'],['S3',2432,U(12,47),'HIGHER','L'],['S3',2045,U(12,50),'LOWER','W'],
];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close, hi:c.max, lo:c.min }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  const ids = [...new Set(TR.map(t => t[1]))]; let rn = 0;
  for (let blk = 0; blk < 3; blk++) { const to = Math.floor(Date.now()/1000) - blk*36000;
    for (const id of ids) { const rid = 'x'+id+'-'+(++rn); reqMap[rid] = id;
      await page.evaluate(o => { const s = window.__btsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r, 150)); } }
  await new Promise(r => setTimeout(r, 4500));
  const rng = c => c ? (c.hi - c.lo) : null, body = c => c ? Math.abs(c.c - c.o) : null;
  console.log(`\n=== 2 candles before entry · prev 2 L5 sessions · C1=breakout candle, C2=the one before ===\n`);
  console.log(`  sess asset    dir    res  C1 range   C2 range   C1/C2   size-trend   (C1body/C2body)`);
  const rows = []; let mism = 0;
  for (const [s,id,exp,dir,r] of TR) {
    const M = got[id]; const t = exp - 120;
    const c1 = M && M.get(t), c2 = M && M.get(t - 60);
    const strike = M && M.get(t), settle = M && M.get(t + 60);
    const recalc = (strike && settle && settle.c !== strike.c) ? ((dir === 'HIGHER') === (settle.c > strike.c) ? 'W' : 'L') : '?';
    if (recalc !== '?' && recalc !== r) mism++;
    const r1 = rng(c1), r2 = rng(c2); const ratio = (r1 && r2) ? r1/r2 : null;
    const trend = ratio == null ? '?' : ratio > 1 ? 'EXPANDING' : 'contracting';
    rows.push({ r, ratio, trend, bodyExp: (body(c1) && body(c2)) ? body(c1) > body(c2) : null });
    const f = (x,d=5)=> x==null?'  --  ':x.toFixed(d);
    console.log(`  ${s}  ${ASSETS[id].padEnd(8)} ${dir.padEnd(6)} ${r}${recalc===r?'✓':'✗'}   ${f(r1).padStart(8)}  ${f(r2).padStart(8)}  ${ratio==null?' -- ':ratio.toFixed(2)}   ${trend.padEnd(11)}  (${body(c1)>body(c2)?'bigger':'smaller'})`);
  }
  console.log(`\n  alignment: ${mism===0?'15/15 results match log ✓':mism+' mismatch ✗'}`);
  const wins = rows.filter(x=>x.r==='W'), losses = rows.filter(x=>x.r==='L');
  const pctExp = a => a.length ? (100*a.filter(x=>x.trend==='EXPANDING').length/a.length).toFixed(0) : '-';
  const pctBody = a => a.length ? (100*a.filter(x=>x.bodyExp).length/a.length).toFixed(0) : '-';
  const avgRatio = a => a.length ? (a.reduce((s,x)=>s+(x.ratio||0),0)/a.length).toFixed(2) : '-';
  console.log(`\n=== SUMMARY (range = high-low) ===`);
  console.log(`  WINS  (n=${wins.length}):  ${pctExp(wins)}% expanding (C1>C2) · ${100-pctExp(wins)}% contracting · avg C1/C2 ratio ${avgRatio(wins)} · ${pctBody(wins)}% bigger body`);
  console.log(`  LOSSES(n=${losses.length}):  ${pctExp(losses)}% expanding (C1>C2) · ${100-pctExp(losses)}% contracting · avg C1/C2 ratio ${avgRatio(losses)} · ${pctBody(losses)}% bigger body`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
