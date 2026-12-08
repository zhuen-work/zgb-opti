// Multi-window backtest: PB Stack 10x20 (baseline, m10<m20) vs 10x20x30 (m10<m20<m30) vs 10x20x60 (m10<m20<m60).
// Same engine as the other multi-window test: stitch 600-candle blocks, slide a window, aggregate wipe-rate + WR.
// Only the THIRD stack MA changes (none / 30 / 60). Everything else identical (3-candle combo, touch, PSAR, MACD, gate).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const SEP = 0.0003;
const BLOCKS = Number(process.env.BLOCKS || 8);
const WIN_MIN = Number(process.env.WIN_MIN || 300);
const STEP_MIN = Number(process.env.STEP_MIN || 60);
const sma = (a,n) => a.length<n ? null : a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
const macdHist = (closes) => { if (closes.length<35) return null; const e12=ema(closes,12),e26=ema(closes,26); const macdLine=closes.map((_,i)=>e12[i]-e26[i]); const signal=ema(macdLine,9); const i=closes.length-1; return macdLine[i]-signal[i]; };
const parabolicSAR = (highs, lows, AFstart=0.02, AFstep=0.02, AFmax=0.20) => {
  const n=highs.length; if (n<2) return {sar:[]};
  const sar=new Array(n); let ep,af,t; sar[0]=lows[0];ep=highs[0];af=AFstart;t='UP';
  for (let i=1;i<n;i++){ let ns=sar[i-1]+af*(ep-sar[i-1]);
    if (t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if (lows[i]<ns){t='DOWN';sar[i]=ep;ep=lows[i];af=AFstart;} else {sar[i]=ns; if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFstep,AFmax);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if (highs[i]>ns){t='UP';sar[i]=ep;ep=highs[i];af=AFstart;} else {sar[i]=ns; if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFstep,AFmax);}} } }
  return {sar};
};
// third: 0 (10x20, no third MA) | 30 | 60
function stackSignal(arr, i, third) {
  if (i < 60 || i+1 >= arr.length) return null;
  const ci = arr.slice(0, i+1).map(c=>c.c);
  const m8=sma(ci,8), m9=sma(ci,9), m10=sma(ci,10), m20=sma(ci,20);
  if (m8==null||m9==null||m10==null||m20==null) return null;
  const c=arr[i].c, o=arr[i].o, hi=arr[i].h, lo=arr[i].l;
  let stackDown, stackUp;
  if (third) {
    const m3 = sma(ci, third); if (m3==null) return null;
    const sepDown=(m20-m10)/m20>SEP && (m3-m20)/m3>SEP, sepUp=(m10-m20)/m20>SEP && (m20-m3)/m3>SEP;
    stackDown = m10<m20 && m20<m3 && sepDown; stackUp = m10>m20 && m20>m3 && sepUp;
  } else {
    const sepDown=(m20-m10)/m20>SEP, sepUp=(m10-m20)/m20>SEP;
    stackDown = m10<m20 && sepDown; stackUp = m10>m20 && sepUp;
  }
  let entry=null;
  if (stackDown){ if(c<m10&&hi>=m10)entry='LOWER'; else if(c<m9&&hi>=m9)entry='LOWER'; else if(c<m8&&hi>=m8)entry='LOWER'; }
  else if (stackUp){ if(c>m10&&lo<=m10)entry='HIGHER'; else if(c>m9&&lo<=m9)entry='HIGHER'; else if(c>m8&&lo<=m8)entry='HIGHER'; }
  if (!entry) return null;
  const sg=c>o, sr=c<o; if (!(entry==='HIGHER'?sr:sg)) return null;
  const p=arr[i-1]; if (!(entry==='HIGHER'?p.c>p.o:p.c<p.o)) return null;
  const pp=arr[i-2]; if (!(entry==='HIGHER'?pp.c<pp.o:pp.c>pp.o)) return null;
  const H=arr.slice(0,i).map(c=>c.h), L=arr.slice(0,i).map(c=>c.l);
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(entry==='HIGHER'?c>sl:c<sl)) return null; }
  const hist=macdHist(ci); if (hist!=null && !(entry==='HIGHER'?hist>0:hist<0)) return null;
  return { dir: entry };
}
const UNIT=0.064, TIER=2.5, MULT=2.15, MAXLOSS=5, MAXWINS=5, DIR_LIMIT=3;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const baseStake=bal=>roundCent(UNIT*Math.floor(bal/TIER));
function simulate(signals) {
  let bal=100, lossStreak=0, wins=0, stake=baseStake(bal), busyUntil=0, maxLS=0, W=0,L=0, taken=0, wiped=false;
  const dirLoss={HIGHER:0,LOWER:0};
  for (const s of signals) {
    if (s.from < busyUntil) continue;
    if (dirLoss[s.dir] >= DIR_LIMIT) continue;
    if (stake > bal) stake = floorCent(bal);
    if (stake <= 0) { wiped=true; break; }
    busyUntil = s.from + 60; taken++;
    if (s.nextC === s.entryC) continue;
    const win = (s.dir==='HIGHER') === (s.nextC > s.entryC);
    if (win) { W++; bal += stake*(PAYOUT[s.id]||0.87); wins++; lossStreak=0; dirLoss.HIGHER=0; dirLoss.LOWER=0; stake=baseStake(bal); if (wins>=MAXWINS) wins=0; }
    else { L++; bal -= stake; lossStreak++; dirLoss[s.dir]++; if (lossStreak>maxLS) maxLS=lossStreak; stake = (lossStreak>=MAXLOSS-1) ? floorCent(bal) : roundCent(stake*MULT); if (lossStreak>=MAXLOSS) { wiped=true; break; } }
  }
  return { taken, W, L, wr:(W+L)?(W/(W+L)*100):null, maxLS, wiped, finalBal:bal };
}
const median = a => { if (!a.length) return 0; const s=[...a].sort((x,y)=>x-y); const m=Math.floor(s.length/2); return s.length%2?s[m]:(s[m-1]+s[m])/2; };
const mean = a => a.length ? a.reduce((x,y)=>x+y,0)/a.length : 0;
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
      for (const c of p.msg.candles) if (c.to-c.from===60) cand[id].set(c.from, {o:c.open,h:c.max,l:c.min,c:c.close});
    }
  });
  await page.evaluate(() => { if (!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);} ; window.__btHooked=true; } }).catch(()=>{});
  for (let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if (ok) break; await new Promise(r=>setTimeout(r,1000)); }
  const nowSec = Math.floor(Date.now()/1000); let rn=0;
  for (let k=0;k<BLOCKS;k++){
    const toK = nowSec - k*36000;
    for (const id of Object.keys(ASSETS)) {
      const rid='bt'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,180));
    }
  }
  await new Promise(r=>setTimeout(r,6000));
  const MODES = { s1020:0, s102030:30, s102060:60 };
  const SIG = { s1020:[], s102030:[], s102060:[] };
  const hist=[]; let tmin=Infinity, tmax=-Infinity;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    hist.push(`${ASSETS[id]}=${arr.length}`);
    for (let i=60;i<arr.length-1;i++){
      tmin=Math.min(tmin,arr[i].from); tmax=Math.max(tmax,arr[i].from);
      const mk=s=>({from:arr[i].from,id:Number(id),dir:s.dir,entryC:arr[i].c,nextC:arr[i+1].c});
      for (const m of Object.keys(MODES)) { const s=stackSignal(arr,i,MODES[m]); if (s) SIG[m].push(mk(s)); }
    }
  }
  for (const m of Object.keys(SIG)) SIG[m].sort((a,b)=>a.from-b.from);
  console.log('HISTORY: '+hist.join(' '));
  console.log(`stitched span: ${new Date(tmin*1000).toISOString()} .. ${new Date(tmax*1000).toISOString()}  (~${((tmax-tmin)/3600).toFixed(1)}h)`);
  console.log(`sliding windows: len=${WIN_MIN}min step=${STEP_MIN}min\n`);
  const WL=WIN_MIN*60, ST=STEP_MIN*60;
  const labels={s1020:'10x20 (m10<m20)      ', s102030:'10x20x30 (m10<m20<m30)', s102060:'10x20x60 (m10<m20<m60)'};
  const agg={}; for (const m of Object.keys(SIG)) agg[m]={n:0,wipes:0,wrs:[],fins:[],trades:[],maxls:[]};
  let nWin=0;
  for (let w=tmin; w+WL<=tmax; w+=ST) {
    nWin++;
    for (const m of Object.keys(SIG)) {
      const seg = SIG[m].filter(s=>s.from>=w && s.from<w+WL);
      const r = simulate(seg);
      const a=agg[m]; a.n++; if (r.wiped) a.wipes++; if (r.wr!=null) a.wrs.push(r.wr); a.fins.push(r.finalBal); a.trades.push(r.taken); a.maxls.push(r.maxLS);
    }
  }
  console.log(`=== AGGREGATE over ${nWin} sliding windows (each = fresh $100, L5) ===\n`);
  console.log('variant                | wipe-rate | mean WR | median $end | mean trades | mean maxLS');
  console.log('-----------------------|-----------|---------|-------------|-------------|-----------');
  for (const m of ['s1020','s102030','s102060']) {
    const a=agg[m];
    console.log(`${labels[m]} |   ${((a.wipes/a.n*100).toFixed(0)+'%').padStart(5)}   | ${(a.wrs.length?mean(a.wrs).toFixed(1)+'%':'n/a').padStart(6)} | ${('$'+median(a.fins).toFixed(2)).padStart(11)} | ${mean(a.trades).toFixed(1).padStart(11)} | ${mean(a.maxls).toFixed(1).padStart(9)}`);
  }
  console.log(`\n(${nWin} windows · raw signals: 10x20=${SIG.s1020.length}  10x20x30=${SIG.s102030.length}  10x20x60=${SIG.s102060.length})`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
