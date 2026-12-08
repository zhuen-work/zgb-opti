// Backtest: PB Stack 3 (baseline, full m10<m20<m60 stack) vs two reduced-stack variants:
//   'm20_60' — stack requires only m20 vs m60 ordering (+ sep on that pair); m10 dropped from the stack test
//   'm10_20' — stack requires only m10 vs m20 ordering (+ sep on that pair); m60 dropped from the stack test
// EVERYTHING ELSE identical to stack3: MA10/9/8 touch trigger, 3-candle combo (R-G-R/G-R-G), PSAR, MACD.
// Fetches 600x 1-min candles per asset (no trading), runs a faithful continuous L5 martingale from $100.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const SEP = 0.0003;
const sma = (a,n) => a.length<n ? null : a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
const macdHist = (closes) => { if (closes.length<35) return null; const e12=ema(closes,12),e26=ema(closes,26); const macdLine=closes.map((_,i)=>e12[i]-e26[i]); const signal=ema(macdLine,9); const i=closes.length-1; return macdLine[i]-signal[i]; };
const parabolicSAR = (highs, lows, AFstart=0.02, AFstep=0.02, AFmax=0.20) => {
  const n=highs.length; if (n<2) return {sar:[],trend:[]};
  const sar=new Array(n),trend=new Array(n); let ep,af,t;
  sar[0]=lows[0];trend[0]='UP';ep=highs[0];af=AFstart;t='UP';
  for (let i=1;i<n;i++){ let ns=sar[i-1]+af*(ep-sar[i-1]);
    if (t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if (lows[i]<ns){t='DOWN';sar[i]=ep;ep=lows[i];af=AFstart;} else {sar[i]=ns; if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFstep,AFmax);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if (highs[i]>ns){t='UP';sar[i]=ep;ep=highs[i];af=AFstart;} else {sar[i]=ns; if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFstep,AFmax);}} }
    trend[i]=t; }
  return {sar,trend};
};
// stackMode: 'full' | 'm20_60' | 'm10_20'. candles=3 + gate always (stack3 base).
function stackSignal(arr, i, stackMode) {
  if (i < 60 || i+1 >= arr.length) return null;
  const closesIncl = arr.slice(0, i+1).map(c=>c.c);
  const m8=sma(closesIncl,8), m9=sma(closesIncl,9), m10=sma(closesIncl,10), m20=sma(closesIncl,20), m60=sma(closesIncl,60);
  if (m8==null||m9==null||m10==null||m20==null||m60==null) return null;
  const c=arr[i].c, o=arr[i].o, hi=arr[i].h, lo=arr[i].l;
  let stackDown, stackUp;
  if (stackMode==='full') {
    const sepDown=(m20-m10)/m20>SEP && (m60-m20)/m60>SEP, sepUp=(m10-m20)/m20>SEP && (m20-m60)/m60>SEP;
    stackDown = m10<m20 && m20<m60 && sepDown; stackUp = m10>m20 && m20>m60 && sepUp;
  } else if (stackMode==='m20_60') {
    const sepDown=(m60-m20)/m60>SEP, sepUp=(m20-m60)/m60>SEP;
    stackDown = m20<m60 && sepDown; stackUp = m20>m60 && sepUp;
  } else { // m10_20
    const sepDown=(m20-m10)/m20>SEP, sepUp=(m10-m20)/m20>SEP;
    stackDown = m10<m20 && sepDown; stackUp = m10>m20 && sepUp;
  }
  let entry=null;
  if (stackDown){ if(c<m10&&hi>=m10)entry='LOWER'; else if(c<m9&&hi>=m9)entry='LOWER'; else if(c<m8&&hi>=m8)entry='LOWER'; }
  else if (stackUp){ if(c>m10&&lo<=m10)entry='HIGHER'; else if(c>m9&&lo<=m9)entry='HIGHER'; else if(c>m8&&lo<=m8)entry='HIGHER'; }
  if (!entry) return null;
  const sigGreen=c>o, sigRed=c<o; if (!(entry==='HIGHER'?sigRed:sigGreen)) return null;
  const p=arr[i-1]; const pGreen=p.c>p.o, pRed=p.c<p.o; if (!(entry==='HIGHER'?pGreen:pRed)) return null;
  const pp=arr[i-2]; const ppGreen=pp.c>pp.o, ppRed=pp.c<pp.o; if (!(entry==='HIGHER'?ppRed:ppGreen)) return null;
  const H=arr.slice(0,i).map(c=>c.h), L=arr.slice(0,i).map(c=>c.l);
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(entry==='HIGHER'?c>sl:c<sl)) return null; }
  const hist=macdHist(closesIncl); if (hist!=null && !(entry==='HIGHER'?hist>0:hist<0)) return null;
  return { dir: entry };
}
const UNIT=0.064, TIER=2.5, MULT=2.15, MAXLOSS=5, MAXWINS=5, DIR_LIMIT=3;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const baseStake=bal=>roundCent(UNIT*Math.floor(bal/TIER));
function simulate(signals, label) {
  let bal=100, lossStreak=0, wins=0, stake=baseStake(bal), busyUntil=0, maxLS=0, W=0,L=0,T=0, taken=0, wiped=false, wipeAt=null;
  const dirLoss={HIGHER:0,LOWER:0}; const tradeLog=[];
  for (const s of signals) {
    if (s.from < busyUntil) continue;
    if (dirLoss[s.dir] >= DIR_LIMIT) continue;
    if (stake > bal) stake = floorCent(bal);
    if (stake <= 0) { wiped=true; wipeAt=s.from; break; }
    busyUntil = s.from + 60; taken++;
    const stakeUsed = stake;
    const tie = s.nextC === s.entryC, win = !tie && ((s.dir==='HIGHER') === (s.nextC > s.entryC));
    if (tie) { T++; tradeLog.push({from:s.from,asset:ASSETS[s.id],dir:s.dir,res:'TIE',stake:stakeUsed,bal,ls:lossStreak}); continue; }
    if (win) { W++; bal += stake*(PAYOUT[s.id]||0.87); wins++; lossStreak=0; dirLoss.HIGHER=0; dirLoss.LOWER=0; stake=baseStake(bal); if (wins>=MAXWINS) wins=0; }
    else { L++; bal -= stake; lossStreak++; dirLoss[s.dir]++; if (lossStreak>maxLS) maxLS=lossStreak; stake = (lossStreak>=MAXLOSS-1) ? floorCent(bal) : roundCent(stake*MULT); if (lossStreak>=MAXLOSS) { wiped=true; wipeAt=s.from; } }
    tradeLog.push({from:s.from,asset:ASSETS[s.id],dir:s.dir,res:win?'WIN':'LOSS',stake:stakeUsed,bal,ls:lossStreak});
    if (wiped) break;
  }
  return { label, signals:signals.length, taken, W, L, T, wr:(W+L)?(W/(W+L)*100):0, maxLS, wiped, wipeAt, finalBal:bal, tradeLog };
}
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
  const toSec = Math.floor(Date.now()/1000); let rn=0;
  for (const id of Object.keys(ASSETS)) {
    const rid='bt'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toSec, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,300));
  }
  await new Promise(r=>setTimeout(r,6000));
  const sigFull=[], sig2060=[], sig1020=[]; const hist=[]; let tmin=Infinity, tmax=-Infinity;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    hist.push(`${ASSETS[id]}=${arr.length}`);
    for (let i=60;i<arr.length-1;i++){
      tmin=Math.min(tmin,arr[i].from); tmax=Math.max(tmax,arr[i].from);
      const mk=s=>({from:arr[i].from,id:Number(id),dir:s.dir,entryC:arr[i].c,nextC:arr[i+1].c});
      const sf=stackSignal(arr,i,'full');   if (sf) sigFull.push(mk(sf));
      const s6=stackSignal(arr,i,'m20_60'); if (s6) sig2060.push(mk(s6));
      const s1=stackSignal(arr,i,'m10_20'); if (s1) sig1020.push(mk(s1));
    }
  }
  for (const a of [sigFull,sig2060,sig1020]) a.sort((x,y)=>x.from-y.from);
  console.log('HISTORY: '+hist.join(' '));
  console.log(`window: ${new Date(tmin*1000).toISOString()} .. ${new Date(tmax*1000).toISOString()}  (~${((tmax-tmin)/3600).toFixed(1)}h)\n`);
  const results=[
    simulate(sigFull,'BASELINE  PB Stack 3 (m10<m20<m60)'),
    simulate(sig2060,'variant   stack m20/m60 only'),
    simulate(sig1020,'variant   stack m10/m20 only') ];
  for (const r of results) {
    console.log(`=== ${r.label} ===`);
    console.log(`  raw signals: ${r.signals}  ·  trades taken: ${r.taken}  ·  ${r.W}W / ${r.L}L / ${r.T}T  ·  winrate ${r.wr.toFixed(1)}%`);
    console.log(`  max loss-streak: ${r.maxLS}/5  ·  WIPED: ${r.wiped ? 'YES @ '+new Date(r.wipeAt*1000).toISOString() : 'no'}  ·  final bal: $${r.finalBal.toFixed(2)}\n`);
  }
  console.log('=== BASELINE trade-by-trade (times in MYT = UTC+8) ===');
  for (const t of results[0].tradeLog) {
    const myt = new Date((t.from+8*3600)*1000).toISOString().replace('T',' ').slice(11,19);
    const day = new Date((t.from+8*3600)*1000).toISOString().slice(5,10);
    console.log(`  ${day} ${myt} MYT  ${t.res.padEnd(4)} ${String(t.asset).padEnd(8)} ${t.dir.padEnd(6)} stake $${t.stake.toFixed(2).padStart(7)} -> bal $${t.bal.toFixed(2).padStart(7)} (LS ${t.ls})`);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
