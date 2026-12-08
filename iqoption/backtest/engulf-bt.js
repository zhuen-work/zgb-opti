// Engulfing-pattern entry backtest vs the live 10x20 baseline.
//   Bearish engulf (prev GREEN, in-progress RED engulfs prev body) -> LOWER
//   Bullish engulf (prev RED, in-progress GREEN engulfs prev body) -> HIGHER
// Tested at 3 gate levels: pure engulf | engulf+stack(m10/m20) | engulf+stack+PSAR+MACD.
// Reports: (A) live wipe window continuous L5 ladder from $140.48; (B) multi-window aggregate fresh $100.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const SEP = 0.0003;
const BLOCKS = Number(process.env.BLOCKS || 10);
const START_BAL = Number(process.env.START_BAL || 140.48);
const WIN_START = Number(process.env.WIN_START || 0);
const WIN_END   = Number(process.env.WIN_END   || 0);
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
// engulf direction at bar i (i = in-progress/entry bar, i-1 = last closed)
function engulfDir(arr, i) {
  const c=arr[i].c, o=arr[i].o, pc=arr[i-1].c, po=arr[i-1].o;
  const curGreen=c>o, curRed=c<o, prevGreen=pc>po, prevRed=pc<po;
  if (prevRed && curGreen && o<=pc && c>=po) return 'HIGHER';   // bullish engulf
  if (prevGreen && curRed && o>=pc && c<=po) return 'LOWER';    // bearish engulf
  return null;
}
// mode: 'pure' | 'stack' | 'full'
function engulfCandidate(arr, i, mode) {
  if (i < 60 || i+1 >= arr.length) return null;
  const dir = engulfDir(arr, i); if (!dir) return null;
  if (mode==='pure') return { dir };
  const ci = arr.slice(0, i+1).map(c=>c.c);
  const m10=sma(ci,10), m20=sma(ci,20); if (m10==null||m20==null) return null;
  const sepDown=(m20-m10)/m20>SEP, sepUp=(m10-m20)/m20>SEP;
  const stackDown = m10<m20 && sepDown, stackUp = m10>m20 && sepUp;
  if (dir==='LOWER' && !stackDown) return null;
  if (dir==='HIGHER' && !stackUp) return null;
  if (mode==='stack') return { dir };
  // full: + PSAR + MACD confluence
  const c=arr[i].c;
  const H=arr.slice(0,i).map(x=>x.h), L=arr.slice(0,i).map(x=>x.l);
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(dir==='HIGHER'?c>sl:c<sl)) return null; }
  const hist=macdHist(ci); if (hist!=null && !(dir==='HIGHER'?hist>0:hist<0)) return null;
  return { dir };
}
const UNIT=0.064, TIER=2.5, MULT=2.15, MAXLOSS=5, MAXWINS=5, DIR_LIMIT=3;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const baseStake=bal=>roundCent(UNIT*Math.floor(bal/TIER));
function simulate(signals, startBal) {
  let bal=startBal, lossStreak=0, wins=0, stake=baseStake(bal), busyUntil=0, maxLS=0, W=0,L=0, taken=0, wiped=false;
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
  return { taken, W, L, wr:(W+L)?(W/(W+L)*100):null, maxLS, wiped, finalBal:roundCent(bal) };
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
      const rid='eg'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,180));
    }
  }
  await new Promise(r=>setTimeout(r,6000));
  const MODES = ['pure','stack','full'];
  const NAME = { pure:'engulf PURE', stack:'engulf + stack', full:'engulf + stack+PSAR+MACD' };
  const SIG = {}; for (const m of MODES) SIG[m]=[];
  let amin=Infinity, amax=-Infinity;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    for (let i=60;i<arr.length-1;i++){
      amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
      for (const m of MODES){ const s=engulfCandidate(arr,i,m); if (s) SIG[m].push({from:arr[i].from,id:Number(id),dir:s.dir,entryC:arr[i].c,nextC:arr[i+1].c}); }
    }
  }
  for (const m of MODES) SIG[m].sort((a,b)=>a.from-b.from);
  // (A) wipe window
  console.log('=== (A) LIVE WIPE WINDOW — continuous L5 ladder from $'+START_BAL.toFixed(2)+' ===\n');
  console.log('strategy                  | signals | trades | W/L   | WR    | maxLS | result   | end $');
  console.log('--------------------------|---------|--------|-------|-------|-------|----------|--------');
  for (const m of MODES) {
    const sig = SIG[m].filter(s=> (!WIN_START||s.from>=WIN_START) && (!WIN_END||s.from<=WIN_END));
    const r = simulate(sig, START_BAL);
    console.log(`${NAME[m].padEnd(25)} | ${String(sig.length).padStart(7)} | ${String(r.taken).padStart(6)} | ${(r.W+'/'+r.L).padStart(5)} | ${(r.wr!=null?r.wr.toFixed(0)+'%':'n/a').padStart(5)} | ${String(r.maxLS).padStart(5)} | ${(r.wiped?'🛑 WIPED ':'survived ')} | $${r.finalBal.toFixed(2)}`);
  }
  // (B) multi-window
  console.log(`\n=== (B) MULTI-WINDOW AGGREGATE — sliding ${WIN_MIN}min step ${STEP_MIN}min, fresh $100 ===\n`);
  const WL=WIN_MIN*60, ST=STEP_MIN*60;
  const agg={}; for (const m of MODES) agg[m]={n:0,wipes:0,wrs:[],fins:[],trades:[],maxls:[]};
  let nWin=0;
  for (let w=amin; w+WL<=amax; w+=ST) {
    nWin++;
    for (const m of MODES) { const seg = SIG[m].filter(s=>s.from>=w && s.from<w+WL); const r=simulate(seg,100); const a=agg[m]; a.n++; if(r.wiped)a.wipes++; if(r.wr!=null)a.wrs.push(r.wr); a.fins.push(r.finalBal); a.trades.push(r.taken); a.maxls.push(r.maxLS); }
  }
  console.log('strategy                  | wipe-rate | mean WR | median $end | mean trades | mean maxLS');
  console.log('--------------------------|-----------|---------|-------------|-------------|-----------');
  for (const m of MODES) { const a=agg[m];
    console.log(`${NAME[m].padEnd(25)} |   ${((a.wipes/a.n*100).toFixed(0)+'%').padStart(5)}   | ${(a.wrs.length?mean(a.wrs).toFixed(1)+'%':'n/a').padStart(6)} | ${('$'+median(a.fins).toFixed(2)).padStart(11)} | ${mean(a.trades).toFixed(1).padStart(11)} | ${mean(a.maxls).toFixed(1).padStart(9)}`);
  }
  console.log(`\n(${nWin} windows · raw signals: pure=${SIG.pure.length} stack=${SIG.stack.length} full=${SIG.full.length})`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
