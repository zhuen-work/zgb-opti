// Regime-gate scan: ATR volatility band + Multi-Timeframe (5m/15m) alignment, on the PSAR-direction base.
// Base signal: each minute candle i, dir = PSAR trend[i] (DOWN->LOWER / UP->HIGHER). entryC=close[i] -> close[i+1].
// Q: does any VOLATILITY bucket or any HTF-ALIGNMENT bucket lift next-candle WR above the 53.5% breakeven, both windows?
// HTF trend is causal: uses the last COMPLETED 5m/15m bar (close vs its SMA20), never the in-progress HTF bar.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const BLOCKS = Number(process.env.BLOCKS || 12), OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);
function psarFull(highs, lows, AFs=0.02, AFp=0.02, AFm=0.20){
  const n=highs.length; const trend=new Array(n).fill(null); if(n<2) return trend;
  let ep,af,t,sar; sar=lows[0]; ep=highs[0]; af=AFs; t='UP'; trend[0]='UP';
  for(let i=1;i<n;i++){ let ns=sar+af*(ep-sar);
    if(t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if(lows[i]<ns){t='DOWN';sar=ep;ep=lows[i];af=AFs;}else{sar=ns;if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFp,AFm);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if(highs[i]>ns){t='UP';sar=ep;ep=highs[i];af=AFs;}else{sar=ns;if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFp,AFm);}} }
    trend[i]=t; }
  return trend;
}
const smaAt = (a,i,n)=>{ if(i<n-1) return null; let s=0; for(let k=i-n+1;k<=i;k++){ if(a[k]==null) return null; s+=a[k]; } return s/n; };
const mytShift=8*3600*1000;
const fmtWR=(W,L)=>{ const N=W+L, wr=N?W/N*100:0, ci=N?1.96*Math.sqrt(0.25/N)*100:0; return {N,wr,ci}; };
function row(label,W,L){ const {N,wr,ci}=fmtWR(W,L); return `${label.padEnd(26)} | ${String(N).padStart(7)} | ${(N?wr.toFixed(1)+'%':'n/a').padStart(6)} | ±${ci.toFixed(1)}pts | ${(wr-53.5>=0?'+':'')}${(wr-53.5).toFixed(1)} ${N&&wr-ci>53.5?'✅':''}`; }

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand = {}; for (const id in ASSETS) cand[id] = new Map(); const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close}); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  const nowSec=Math.floor(Date.now()/1000); const baseTo=nowSec-OFFSET_DAYS*86400; let rn=0;
  for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of Object.keys(ASSETS)){ const rid='rs'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,6000));

  const sigs=[]; let amin=Infinity, amax=-Infinity;
  for(const id of Object.keys(ASSETS)){
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<120) continue;
    const hi=arr.map(c=>c.h), lo=arr.map(c=>c.l), cl=arr.map(c=>c.c);
    const trend=psarFull(hi,lo);
    // ATR(14) % of price
    const tr=arr.map((c,i)=> i===0?c.h-c.l:Math.max(c.h-c.l, Math.abs(c.h-arr[i-1].c), Math.abs(c.l-arr[i-1].c)));
    // HTF resample: bucket->trend (last completed bar's close vs SMA20 of HTF closes)
    function htfTrendMap(sec){
      const buckets=new Map();
      for(const c of arr){ const bf=Math.floor(c.from/sec)*sec; buckets.set(bf,c.c); }  // last close in bucket
      const bfs=[...buckets.keys()].sort((a,b)=>a-b); const closes=bfs.map(f=>buckets.get(f));
      const tmap=new Map();
      for(let j=0;j<bfs.length;j++){ const ma=smaAt(closes,j,20); if(ma==null){ tmap.set(bfs[j],null); continue; } tmap.set(bfs[j], closes[j]>ma?'UP':'DOWN'); }
      return {tmap,sec};
    }
    const h5=htfTrendMap(300), h15=htfTrendMap(900);
    for(let i=60;i<arr.length-1;i++){
      if(trend[i]==null) continue;
      let atr=0; for(let k=i-13;k<=i;k++) atr+=tr[k]; atr/=14; const atrp=atr/cl[i];
      const dir = trend[i]==='DOWN' ? 'LOWER':'HIGHER';
      const prev5  = h5.tmap.get(Math.floor(arr[i].from/300)*300 - 300) || null;     // last completed 5m bar
      const prev15 = h15.tmap.get(Math.floor(arr[i].from/900)*900 - 900) || null;
      const dirTrend = dir==='LOWER'?'DOWN':'UP';
      sigs.push({from:arr[i].from, dir, entryC:arr[i].c, nextC:arr[i+1].c, atrp,
        a5: prev5==null?null:(prev5===dirTrend), a15: prev15==null?null:(prev15===dirTrend)});
      amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
    }
  }
  const mt=new Date(Date.now()+mytShift); const todayStart=Math.floor((Date.UTC(mt.getUTCFullYear(),mt.getUTCMonth(),mt.getUTCDate())-mytShift)/1000);
  const VIEWS = OFFSET_DAYS===0
    ? [['TODAY (MYT)', s=>s.from>=todayStart], [`IN-SAMPLE ~${((amax-amin)/3600).toFixed(0)}h`, ()=>true]]
    : [[`OOS ~${((amax-amin)/3600).toFixed(0)}h`, ()=>true]];
  const won = s => (s.dir==='HIGHER')===(s.nextC>s.entryC);
  console.log(`\n=== REGIME SCAN (PSAR-direction base) ${OFFSET_DAYS?`[OOS ${OFFSET_DAYS}d]`:''} · breakeven 53.5% ===`);

  for(const [vlabel,vfilt] of VIEWS){
    const view=sigs.filter(s=>vfilt(s) && s.nextC!==s.entryC);
    // ATR quintiles (within this view)
    const atrs=view.map(s=>s.atrp).sort((a,b)=>a-b);
    const q=p=> atrs.length?atrs[Math.min(atrs.length-1,Math.floor(p*atrs.length))]:0;
    const cuts=[q(0.2),q(0.4),q(0.6),q(0.8)];
    const qOf=a=> a<=cuts[0]?0:a<=cuts[1]?1:a<=cuts[2]?2:a<=cuts[3]?3:4;
    const QW=[0,0,0,0,0],QL=[0,0,0,0,0];
    for(const s of view){ const b=qOf(s.atrp); if(won(s))QW[b]++;else QL[b]++; }
    console.log(`\n----- ${vlabel} -----`);
    console.log(`[ATR band]  bucket            | trades  | raw WR | 95% CI    | vs BE`);
    console.log(`            ------------------|---------|--------|-----------|------`);
    const qn=['Q1 lowest vol','Q2','Q3','Q4','Q5 highest vol'];
    for(let b=0;b<5;b++) console.log('            '+row(qn[b],QW[b],QL[b]));
    // MTF alignment
    const buckets={ a5:[0,0], x5:[0,0], a15:[0,0], x15:[0,0], aBoth:[0,0], xBoth:[0,0] };
    for(const s of view){ const w=won(s)?0:1;
      if(s.a5===true)buckets.a5[w]++; if(s.a5===false)buckets.x5[w]++;
      if(s.a15===true)buckets.a15[w]++; if(s.a15===false)buckets.x15[w]++;
      if(s.a5===true&&s.a15===true)buckets.aBoth[w]++; if(s.a5===false&&s.a15===false)buckets.xBoth[w]++; }
    console.log(`[MTF align] bucket            | trades  | raw WR | 95% CI    | vs BE`);
    console.log(`            ------------------|---------|--------|-----------|------`);
    const ml=[['aligned 5m',buckets.a5],['against 5m',buckets.x5],['aligned 15m',buckets.a15],['against 15m',buckets.x15],['aligned BOTH 5m+15m',buckets.aBoth],['against BOTH',buckets.xBoth]];
    for(const [lab,bk] of ml) console.log('            '+row(lab,bk[0],bk[1]));
  }
  console.log(`\n(trades = W+L · ✅ = CI lower bound clears breakeven · base WR ~50%)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
