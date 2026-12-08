// End-to-end empirical validation: does the backtest's close[i]->close[i+1] model reproduce the REAL broker outcomes?
// Replays the 18 actual live trades from 2026-06-07 (asset, dir, exact expiry from iid, entry fill from SIGNAL log, real WIN/LOSS).
//   Live mechanics (confirmed from code + iid): entry ~1s before a minute boundary (= close of candle ending at exp-60),
//   option settles at exp (= close of candle ending at exp). So entry candle from = exp-120, settle candle from = exp-60.
// Predict HIGHER win if settle_close > strike. Compare to actual. Read-only (CDP candle fetch + local compare).
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP' };
const BLOCKS = Number(process.env.BLOCKS || 3);
const T = s => Math.floor(Date.parse(s)/1000);
// the 18 actual placed trades, in order. exp = option expiry (UTC). strike = SIGNAL entry close (bot's fill). actual = real broker result.
const TRADES = [
  {aid:2270,dir:'HIGHER',exp:'2026-06-07T03:16:00Z',strike:62544.895,actual:'LOSS'},
  {aid:2432,dir:'LOWER', exp:'2026-06-07T03:21:00Z',strike:4.155,    actual:'LOSS'},
  {aid:2432,dir:'LOWER', exp:'2026-06-07T03:41:00Z',strike:4.168,    actual:'WIN'},
  {aid:1978,dir:'HIGHER',exp:'2026-06-07T03:46:00Z',strike:59.628,   actual:'WIN'},
  {aid:2436,dir:'LOWER', exp:'2026-06-07T04:28:00Z',strike:61.621,   actual:'WIN'},
  {aid:2270,dir:'HIGHER',exp:'2026-06-07T04:33:00Z',strike:62614.007,actual:'LOSS'},
  {aid:2436,dir:'LOWER', exp:'2026-06-07T04:53:00Z',strike:61.533,   actual:'WIN'},
  {aid:1971,dir:'HIGHER',exp:'2026-06-07T05:56:00Z',strike:7459.542, actual:'WIN'},
  {aid:2432,dir:'LOWER', exp:'2026-06-07T06:07:00Z',strike:4.214,    actual:'WIN'},
  {aid:1978,dir:'HIGHER',exp:'2026-06-07T06:34:00Z',strike:61.304,   actual:'LOSS'},
  {aid:1971,dir:'HIGHER',exp:'2026-06-07T06:48:00Z',strike:7480.897, actual:'LOSS'},
  {aid:2270,dir:'LOWER', exp:'2026-06-07T07:49:00Z',strike:62440.448,actual:'LOSS'},
  {aid:2436,dir:'LOWER', exp:'2026-06-07T07:56:00Z',strike:61.510,   actual:'WIN'},
  {aid:2436,dir:'HIGHER',exp:'2026-06-07T08:17:00Z',strike:61.662,   actual:'LOSS'},
  {aid:1978,dir:'LOWER', exp:'2026-06-07T08:44:00Z',strike:61.483,   actual:'LOSS'},
  {aid:1971,dir:'HIGHER',exp:'2026-06-07T09:13:00Z',strike:7447.213, actual:'LOSS'},
  {aid:1971,dir:'HIGHER',exp:'2026-06-07T09:29:00Z',strike:7464.851, actual:'LOSS'},
  {aid:2432,dir:'HIGHER',exp:'2026-06-07T09:37:00Z',strike:4.097,    actual:'LOSS'},
];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const cand = {}; for (const id in ASSETS) cand[id] = new Map();
  const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name==='candles' && p.msg && Array.isArray(p.msg.candles)) {
      const id = reqMap[p.request_id]; if (!id || !cand[id]) return;
      for (const c of p.msg.candles) if (c.to-c.from===60) cand[id].set(c.from, c.close);
    }
  });
  await page.evaluate(() => { if (!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);} ; window.__btHooked=true; } }).catch(()=>{});
  for (let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if (ok) break; await new Promise(r=>setTimeout(r,1000)); }
  const nowSec = Math.floor(Date.now()/1000); let rn=0;
  for (let k=0;k<BLOCKS;k++){
    const toK = nowSec - k*36000;
    for (const id of Object.keys(ASSETS)) {
      const rid='v'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160));
    }
  }
  await new Promise(r=>setTimeout(r,6000));
  console.log('trade | asset    dir    | exp(UTC) | strike      entryC[exp-120]  settleC[exp-60] | pred  actual  match');
  console.log('------|-----------------|----------|--------------------------------------------- |--------------------');
  let matchSig=0, matchCandle=0, ties=0, usable=0, sigOkAlign=0;
  TRADES.forEach((t,i)=>{
    const exp=T(t.exp); const entryFrom=exp-120, settleFrom=exp-60;
    const ec = cand[t.aid].get(entryFrom);   // entry candle close (≈ strike)
    const sc = cand[t.aid].get(settleFrom);  // settlement candle close (price at exp)
    if (ec==null||sc==null){ console.log(`#${String(i+1).padStart(2)}   | ${ASSETS[t.aid].padEnd(8)} ${t.dir.padEnd(6)} | ${t.exp.slice(11,16)}   | MISSING CANDLE (ec=${ec} sc=${sc})`); return; }
    usable++;
    if (Math.abs(ec - t.strike) <= Math.abs(t.strike)*0.0005) sigOkAlign++;  // entry candle close ~ logged strike (alignment check)
    const predSig = sc===t.strike ? 'TIE' : ((t.dir==='HIGHER') === (sc > t.strike) ? 'WIN' : 'LOSS');
    const predCandle = sc===ec ? 'TIE' : ((t.dir==='HIGHER') === (sc > ec) ? 'WIN' : 'LOSS');
    if (predSig==='TIE') ties++;
    if (predSig===t.actual) matchSig++;
    if (predCandle===t.actual) matchCandle++;
    const mk = predSig===t.actual ? '✓' : '✗';
    console.log(`#${String(i+1).padStart(2)}   | ${ASSETS[t.aid].padEnd(8)} ${t.dir.padEnd(6)} | ${t.exp.slice(11,16)}   | ${String(t.strike).padStart(10)}  ${String(ec).padStart(11)}  ${String(sc).padStart(13)} | ${predSig.padEnd(5)} ${t.actual.padEnd(6)} ${mk}`);
  });
  console.log(`\nusable trades: ${usable}/${TRADES.length}`);
  console.log(`entry-candle-close ≈ logged strike (alignment OK): ${sigOkAlign}/${usable}`);
  console.log(`MODEL MATCH (strike-based, faithful): ${matchSig}/${usable} = ${(matchSig/usable*100).toFixed(1)}%   [ties: ${ties}]`);
  console.log(`MODEL MATCH (close[i]->close[i+1] candle-based): ${matchCandle}/${usable} = ${(matchCandle/usable*100).toFixed(1)}%`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
