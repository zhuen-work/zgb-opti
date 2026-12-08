// Would a STRONGER MACD gate have prevented the 2026-06-07 wipe? — 10x20 only.
// Base entry = stack(m10<m20)+sep+touch(m10/9/8)+3-candle color+PSAR (everything EXCEPT macd).
// Then apply different MACD gate variants and replay the live window as one continuous L5 ladder from $140.48.
// Read-only: fetches candles over CDP, simulates locally.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const SEP = 0.0003;
const BLOCKS = Number(process.env.BLOCKS || 10);
const START_BAL = Number(process.env.START_BAL || 140.48);
const WIN_START = Number(process.env.WIN_START || 0);
const WIN_END   = Number(process.env.WIN_END   || 0);
const sma = (a,n) => a.length<n ? null : a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
// MACD histogram series (line - signal) for the whole closes array
const macdHistSeries = (closes) => { if (closes.length<35) return null; const e12=ema(closes,12),e26=ema(closes,26); const macdLine=closes.map((_,i)=>e12[i]-e26[i]); const signal=ema(macdLine,9); return macdLine.map((v,i)=>v-signal[i]); };
const parabolicSAR = (highs, lows, AFstart=0.02, AFstep=0.02, AFmax=0.20) => {
  const n=highs.length; if (n<2) return {sar:[]};
  const sar=new Array(n); let ep,af,t; sar[0]=lows[0];ep=highs[0];af=AFstart;t='UP';
  for (let i=1;i<n;i++){ let ns=sar[i-1]+af*(ep-sar[i-1]);
    if (t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if (lows[i]<ns){t='DOWN';sar[i]=ep;ep=lows[i];af=AFstart;} else {sar[i]=ns; if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFstep,AFmax);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if (highs[i]>ns){t='UP';sar[i]=ep;ep=highs[i];af=AFstart;} else {sar[i]=ns; if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFstep,AFmax);}} } }
  return {sar};
};
// base entry WITHOUT macd; also returns histNow, histPrev, close for gate tests
function baseEntry(arr, i) {
  if (i < 60 || i+1 >= arr.length) return null;
  const ci = arr.slice(0, i+1).map(c=>c.c);
  const m8=sma(ci,8), m9=sma(ci,9), m10=sma(ci,10), m20=sma(ci,20);
  if (m8==null||m9==null||m10==null||m20==null) return null;
  const c=arr[i].c, o=arr[i].o, hi=arr[i].h, lo=arr[i].l;
  const sepDown=(m20-m10)/m20>SEP, sepUp=(m10-m20)/m20>SEP;
  const stackDown = m10<m20 && sepDown, stackUp = m10>m20 && sepUp;
  let entry=null;
  if (stackDown){ if(c<m10&&hi>=m10)entry='LOWER'; else if(c<m9&&hi>=m9)entry='LOWER'; else if(c<m8&&hi>=m8)entry='LOWER'; }
  else if (stackUp){ if(c>m10&&lo<=m10)entry='HIGHER'; else if(c>m9&&lo<=m9)entry='HIGHER'; else if(c>m8&&lo<=m8)entry='HIGHER'; }
  if (!entry) return null;
  const sg=c>o, sr=c<o; if (!(entry==='HIGHER'?sr:sg)) return null;
  const p=arr[i-1]; if (!(entry==='HIGHER'?p.c>p.o:p.c<p.o)) return null;
  const pp=arr[i-2]; if (!(entry==='HIGHER'?pp.c<pp.o:pp.c>pp.o)) return null;
  const H=arr.slice(0,i).map(c=>c.h), L=arr.slice(0,i).map(c=>c.l);
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(entry==='HIGHER'?c>sl:c<sl)) return null; }
  const hs = macdHistSeries(ci);
  const histNow = hs ? hs[hs.length-1] : null;
  const histPrev = hs && hs.length>=2 ? hs[hs.length-2] : null;
  return { dir: entry, c, histNow, histPrev };
}
// MACD gate variants. Each returns true=pass.
function macdGate(mode, dir, hn, hp, close) {
  if (hn==null) return true;                       // no macd available → don't block (matches live)
  const up = dir==='HIGHER';
  const signOK = up ? hn>0 : hn<0;
  if (mode==='none') return true;
  if (mode==='sign') return signOK;                                       // current live gate
  const rel = Math.abs(hn)/close;                                          // momentum magnitude normalized to price
  if (mode==='mag5')  return signOK && rel > 0.00005;
  if (mode==='mag10') return signOK && rel > 0.0001;
  if (mode==='mag20') return signOK && rel > 0.0002;
  if (mode==='rising') return signOK && hp!=null && Math.abs(hn) > Math.abs(hp);    // histogram strengthening
  if (mode==='rise+mag10') return signOK && rel>0.0001 && hp!=null && Math.abs(hn) > Math.abs(hp);
  return signOK;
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
      const rid='mg'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,180));
    }
  }
  await new Promise(r=>setTimeout(r,6000));
  // collect base entries (no macd) with hist values
  const base=[]; let tmin=Infinity, tmax=-Infinity;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    for (let i=60;i<arr.length-1;i++){
      if (WIN_START && arr[i].from < WIN_START) continue;
      if (WIN_END   && arr[i].from > WIN_END)   continue;
      const s=baseEntry(arr,i); if (!s) continue;
      tmin=Math.min(tmin,arr[i].from); tmax=Math.max(tmax,arr[i].from);
      base.push({from:arr[i].from,id:Number(id),dir:s.dir,entryC:arr[i].c,nextC:arr[i+1].c,hn:s.histNow,hp:s.histPrev,c:s.c});
    }
  }
  base.sort((a,b)=>a.from-b.from);
  console.log(`replay window: ${new Date(tmin*1000).toISOString()} .. ${new Date(tmax*1000).toISOString()}  (~${((tmax-tmin)/3600).toFixed(1)}h)`);
  console.log(`start balance: $${START_BAL.toFixed(2)} · 10x20 · continuous L5 ladder · base entries (pre-macd): ${base.length}\n`);
  const MODES = ['none','sign','mag5','mag10','mag20','rising','rise+mag10'];
  const NAME = { none:'no MACD gate', sign:'sign only (LIVE)', mag5:'sign + |h|/px>0.005%', mag10:'sign + |h|/px>0.01%', mag20:'sign + |h|/px>0.02%', rising:'sign + rising hist', 'rise+mag10':'sign + rising + mag0.01%' };
  console.log('macd gate                  | signals | trades | W/L   | WR    | maxLS | result   | end $');
  console.log('---------------------------|---------|--------|-------|-------|-------|----------|--------');
  for (const m of MODES) {
    const sig = base.filter(s=>macdGate(m,s.dir,s.hn,s.hp,s.c));
    const r = simulate(sig, START_BAL);
    const res = r.wiped ? '🛑 WIPED ' : 'survived ';
    console.log(`${NAME[m].padEnd(26)} | ${String(sig.length).padStart(7)} | ${String(r.taken).padStart(6)} | ${(r.W+'/'+r.L).padStart(5)} | ${(r.wr!=null?r.wr.toFixed(0)+'%':'n/a').padStart(5)} | ${String(r.maxLS).padStart(5)} | ${res} | $${r.finalBal.toFixed(2)}`);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
