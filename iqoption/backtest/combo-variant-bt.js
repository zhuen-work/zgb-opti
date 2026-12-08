// Candle-combo comparison on 10x20: current LIVE (R-G-R / G-R-G) vs PROPOSED (G-R-R / R-G-G) vs none.
// Base candidate = stack(m10<m20)+sep+touch(m10/9/8)+PSAR+MACD-sign (everything EXCEPT the color combo).
// Captures the 3 candle colors (sig=in-progress, prev=last closed, prevPrev), then each combo variant filters.
// Two reports: (A) continuous L5 ladder over the live wipe window from $140.48; (B) multi-window aggregate (fresh $100).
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
const TOUCH = process.env.TOUCH || '109';   // '109' = MA10+MA9 touch, '10' = MA10-only
const OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);   // shift the whole fetch window back N days (for testing older, non-overlapping weeks)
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
// base candidate WITHOUT color combo; returns dir + the 3 candle colors
function baseCandidate(arr, i) {
  if (i < 60 || i+1 >= arr.length) return null;
  const ci = arr.slice(0, i+1).map(c=>c.c);
  const m8=sma(ci,8), m9=sma(ci,9), m10=sma(ci,10), m20=sma(ci,20);
  if (m8==null||m9==null||m10==null||m20==null) return null;
  const c=arr[i].c, o=arr[i].o, hi=arr[i].h, lo=arr[i].l;
  const sepDown=(m20-m10)/m20>SEP, sepUp=(m10-m20)/m20>SEP;
  const stackDown = m10<m20 && sepDown, stackUp = m10>m20 && sepUp;
  let entry=null;   // touch depth via env TOUCH: '109'=MA10+MA9 (default), '10'=MA10 only
  const useM9 = TOUCH.includes('9');
  if (stackDown){ if(c<m10&&hi>=m10)entry='LOWER'; else if(useM9&&c<m9&&hi>=m9)entry='LOWER'; }
  else if (stackUp){ if(c>m10&&lo<=m10)entry='HIGHER'; else if(useM9&&c>m9&&lo<=m9)entry='HIGHER'; }
  if (!entry) return null;
  // PSAR confluence
  const H=arr.slice(0,i).map(c=>c.h), L=arr.slice(0,i).map(c=>c.l);
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(entry==='HIGHER'?c>sl:c<sl)) return null; }
  // MACD sign confluence (the live gate)
  const hist=macdHist(ci); if (hist!=null && !(entry==='HIGHER'?hist>0:hist<0)) return null;
  // capture 3 candle colors (newest = sig/in-progress = arr[i])
  const col = k => arr[k].c>arr[k].o ? 'G' : (arr[k].c<arr[k].o ? 'R' : '-');
  return { dir: entry, sig: col(i), prev: col(i-1), prevPrev: col(i-2) };
}
// combo variants: return true=pass. Colors are sig (in-progress), prev (last closed), prevPrev.
function comboGate(mode, dir, sig, prev, prevPrev) {
  const up = dir==='HIGHER';
  if (mode==='none') return true;
  if (mode==='live') {        // R-G-R (HIGHER) / G-R-G (LOWER)  — prevPrev,prev,sig
    return up ? (prevPrev==='R' && prev==='G' && sig==='R')
              : (prevPrev==='G' && prev==='R' && sig==='G');
  }
  if (mode==='proposed') {    // G-R-R (HIGHER) / R-G-G (LOWER)
    return up ? (prevPrev==='G' && prev==='R' && sig==='R')
              : (prevPrev==='R' && prev==='G' && sig==='G');
  }
  if (mode==='trend2') {      // G-G-R (HIGHER) / R-R-G (LOWER) — two trend bars then fade
    return up ? (prevPrev==='G' && prev==='G' && sig==='R')
              : (prevPrev==='R' && prev==='R' && sig==='G');
  }
  if (mode==='both') {        // live R-G-R/G-R-G  OR  trend2 G-G-R/R-R-G (sig fade, prev anything, prevPrev = same as prev's allowed set)
    return comboGate('live',dir,sig,prev,prevPrev) || comboGate('trend2',dir,sig,prev,prevPrev);
  }
  return true;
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
  const nowSec = Math.floor(Date.now()/1000); const baseTo = nowSec - OFFSET_DAYS*86400; let rn=0;
  for (let k=0;k<BLOCKS;k++){
    const toK = baseTo - k*36000;
    for (const id of Object.keys(ASSETS)) {
      const rid='cv'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,180));
    }
  }
  await new Promise(r=>setTimeout(r,6000));
  // build full base-candidate list with colors + timing
  const all=[]; let amin=Infinity, amax=-Infinity;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    for (let i=60;i<arr.length-1;i++){
      const s=baseCandidate(arr,i); if (!s) continue;
      amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
      all.push({from:arr[i].from,id:Number(id),dir:s.dir,entryC:arr[i].c,nextC:arr[i+1].c,sig:s.sig,prev:s.prev,prevPrev:s.prevPrev});
    }
  }
  all.sort((a,b)=>a.from-b.from);
  const MODES = ['none','live','trend2','both'];
  const NAME = { none:'no combo (any colors)', live:'LIVE  R-G-R / G-R-G', proposed:'PROP  G-R-R / R-G-G', trend2:'TRND2 G-G-R / R-R-G', both:'BOTH  RGR/GRG + GGR/RRG' };

  // (A) wipe-window continuous ladder
  console.log(`### TOUCH = ${TOUCH} (${TOUCH.includes('9')?'MA10+MA9':'MA10-only'}) ###`);
  console.log('=== (A) LIVE WIPE WINDOW — continuous L5 ladder from $'+START_BAL.toFixed(2)+' ===');
  const wmin = WIN_START||amin, wmax = WIN_END||amax;
  console.log(`window: ${new Date(Math.max(wmin,amin)*1000).toISOString()} .. ${new Date(Math.min(wmax,amax)*1000).toISOString()}\n`);
  console.log('combo                  | signals | trades | W/L   | WR    | maxLS | result   | end $');
  console.log('-----------------------|---------|--------|-------|-------|-------|----------|--------');
  for (const m of MODES) {
    const sig = all.filter(s=> (!WIN_START||s.from>=WIN_START) && (!WIN_END||s.from<=WIN_END) && comboGate(m,s.dir,s.sig,s.prev,s.prevPrev));
    const r = simulate(sig, START_BAL);
    console.log(`${NAME[m].padEnd(22)} | ${String(sig.length).padStart(7)} | ${String(r.taken).padStart(6)} | ${(r.W+'/'+r.L).padStart(5)} | ${(r.wr!=null?r.wr.toFixed(0)+'%':'n/a').padStart(5)} | ${String(r.maxLS).padStart(5)} | ${(r.wiped?'🛑 WIPED ':'survived ')} | $${r.finalBal.toFixed(2)}`);
  }

  // (B) multi-window aggregate, fresh $100 per window
  console.log(`\n=== (B) MULTI-WINDOW AGGREGATE — sliding ${WIN_MIN}min step ${STEP_MIN}min, fresh $100 ===\n`);
  const WL=WIN_MIN*60, ST=STEP_MIN*60;
  const agg={}; for (const m of MODES) agg[m]={n:0,wipes:0,wrs:[],fins:[],trades:[],maxls:[]};
  let nWin=0;
  for (let w=amin; w+WL<=amax; w+=ST) {
    nWin++;
    for (const m of MODES) {
      const seg = all.filter(s=>s.from>=w && s.from<w+WL && comboGate(m,s.dir,s.sig,s.prev,s.prevPrev));
      const r = simulate(seg, 100);
      const a=agg[m]; a.n++; if (r.wiped) a.wipes++; if (r.wr!=null) a.wrs.push(r.wr); a.fins.push(r.finalBal); a.trades.push(r.taken); a.maxls.push(r.maxLS);
    }
  }
  console.log('combo                  | wipe-rate | mean WR | median $end | mean trades | mean maxLS');
  console.log('-----------------------|-----------|---------|-------------|-------------|-----------');
  for (const m of MODES) { const a=agg[m];
    console.log(`${NAME[m].padEnd(22)} |   ${((a.wipes/a.n*100).toFixed(0)+'%').padStart(5)}   | ${(a.wrs.length?mean(a.wrs).toFixed(1)+'%':'n/a').padStart(6)} | ${('$'+median(a.fins).toFixed(2)).padStart(11)} | ${mean(a.trades).toFixed(1).padStart(11)} | ${mean(a.maxls).toFixed(1).padStart(9)}`);
  }
  console.log(`\n(${nWin} windows · raw base candidates: ${all.length})`);

  // (C) RAW SIGNAL HIT-RATE — every signal tested once, no martingale/balance path. The true sample size + unbiased WR.
  console.log(`\n=== (C) RAW SIGNAL HIT-RATE — full span, every signal counted once (no martingale) ===\n`);
  console.log('combo                  | signals tested | W     | L     | ties | raw WR');
  console.log('-----------------------|----------------|-------|-------|------|-------');
  for (const m of MODES) {
    let N=0,W=0,L=0,T=0;
    for (const s of all) {
      if (!comboGate(m,s.dir,s.sig,s.prev,s.prevPrev)) continue;
      if (s.nextC===s.entryC) { T++; continue; }
      const win=(s.dir==='HIGHER')===(s.nextC>s.entryC); if(win)W++;else L++; N++;
    }
    console.log(`${NAME[m].padEnd(22)} | ${String(W+L+T).padStart(14)} | ${String(W).padStart(5)} | ${String(L).padStart(5)} | ${String(T).padStart(4)} | ${(N?(W/N*100).toFixed(1)+'%':'n/a').padStart(6)}`);
  }

  // (D) NORMALIZED-N WR — every combo subsampled (evenly spaced) to the SAME trade count so WR is compared apples-to-apples.
  const REAL = ['live','trend2','both'];
  const outcomes = {};
  for (const m of REAL) {
    const o=[]; for (const s of all){ if(!comboGate(m,s.dir,s.sig,s.prev,s.prevPrev)) continue; if(s.nextC===s.entryC) continue; o.push((s.dir==='HIGHER')===(s.nextC>s.entryC)); }
    outcomes[m]=o;
  }
  const minN = Math.min(...REAL.map(m=>outcomes[m].length));
  console.log(`\n=== (D) NORMALIZED to ${minN} trades each (evenly-spaced subsample) — apples-to-apples WR ===\n`);
  console.log('combo                  | N (norm) | W     | L     | WR');
  console.log('-----------------------|----------|-------|-------|-------');
  for (const m of REAL) {
    const o=outcomes[m]; const stride=o.length/minN; let W=0,L=0,n=0;
    for (let k=0;k<minN;k++){ const idx=Math.floor(k*stride); if(o[idx])W++;else L++; n++; }
    console.log(`${NAME[m].padEnd(22)} | ${String(n).padStart(8)} | ${String(W).padStart(5)} | ${String(L).padStart(5)} | ${(W/n*100).toFixed(1).padStart(5)}%`);
  }
  console.log(`\n(95% CI half-width at this N ≈ ±${(1.96*Math.sqrt(0.25/minN)*100).toFixed(1)}pts · breakeven ≈ 53.5%)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
