// Timeframe scan — does the SAME 10x20 signal have a better WR on higher timeframes (less 1-min noise)?
// Applies the live 10x20 rule (stack m10<m20 + sep + MA60 gate + MA10/9 touch + UNION combo + PSAR + MACD)
// to 1m / 5m / 15m candles (5m & 15m resampled from 1m, full buckets only). Expiry = 1 bar of that TF:
//   entryC = close[i], nextC = close[i+1] on that TF series. today / IS / OOS, trades shown. breakeven 53.5%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const BLOCKS = Number(process.env.BLOCKS || 12), OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0), PB_SEP=0.0003;
const rollingSMA=(a,n)=>{ const o=new Array(a.length).fill(null); let s=0; for(let i=0;i<a.length;i++){ s+=a[i]; if(i>=n)s-=a[i-n]; if(i>=n-1)o[i]=s/n; } return o; };
const emaArr=(a,n)=>{ const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
const macdHistArr=(cl)=>{ const e12=emaArr(cl,12),e26=emaArr(cl,26); const ml=cl.map((_,i)=>e12[i]-e26[i]); const sg=emaArr(ml,9); return cl.map((_,i)=> cl.length<35?null:ml[i]-sg[i]); };
function psarSar(highs,lows,AFs=0.02,AFp=0.02,AFm=0.20){ const n=highs.length; const sar=new Array(n).fill(null); if(n<2)return sar; let ep,af,t,s; s=lows[0];ep=highs[0];af=AFs;t='UP';sar[0]=s;
  for(let i=1;i<n;i++){ let ns=s+af*(ep-s);
    if(t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if(lows[i]<ns){t='DOWN';s=ep;ep=lows[i];af=AFs;}else{s=ns;if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFp,AFm);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if(highs[i]>ns){t='UP';s=ep;ep=highs[i];af=AFs;}else{s=ns;if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFp,AFm);}} }
    sar[i]=s; } return sar; }
function resample(arr, n){ // arr = 1-min OHLC sorted; n = minutes per bar. full buckets only.
  if(n===1) return arr;
  const sec=n*60, bk=new Map();
  for(const c of arr){ const bf=Math.floor(c.from/sec)*sec; if(!bk.has(bf)) bk.set(bf,[]); bk.get(bf).push(c); }
  const out=[];
  for(const [bf,cs] of [...bk.entries()].sort((a,b)=>a[0]-b[0])){ if(cs.length!==n) continue; // require complete bar
    cs.sort((a,b)=>a.from-b.from);
    out.push({from:bf, o:cs[0].o, c:cs[cs.length-1].c, h:Math.max(...cs.map(x=>x.h)), l:Math.min(...cs.map(x=>x.l))}); }
  return out;
}
function pbSignals(arr){ // 10x20 rule on any-TF OHLC array. returns [{from,entryC,nextC,dir}]
  const out=[]; if(arr.length<70) return out;
  const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
  const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
  const col=arr.map(c=> c.c>c.o?'G':(c.c<c.o?'R':'-'));
  for(let i=60;i<arr.length-1;i++){
    if(m9[i]==null||m60[i]==null) continue;
    const c=cl[i],h=hi[i],l=lo[i];
    const sepD=(m20[i]-m10[i])/m20[i]>PB_SEP, sepU=(m10[i]-m20[i])/m20[i]>PB_SEP;
    const sd=m10[i]<m20[i]&&sepD&&m20[i]<m60[i], su=m10[i]>m20[i]&&sepU&&m20[i]>m60[i];
    let dir=null;
    if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; }
    else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
    if(!dir) continue;
    const sig=col[i],prev=col[i-1],pp=col[i-2];
    const sigOK=dir==='HIGHER'?sig==='R':sig==='G', prevOK=dir==='HIGHER'?prev==='G':prev==='R', ppOK=(pp==='G'||pp==='R');
    if(!(sigOK&&prevOK&&ppOK)) continue;
    if(sar[i-1]!=null && !(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1])) continue;
    if(hist[i]!=null && !(dir==='HIGHER'?hist[i]>0:hist[i]<0)) continue;
    out.push({from:arr[i].from, entryC:c, nextC:cl[i+1], dir});
  }
  return out;
}
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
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
  // more history for higher-TF sample: 18 blocks
  const NB = Number(process.env.BLOCKS||18);
  for(let k=0;k<NB;k++){ const toK=baseTo-k*36000; for(const id of Object.keys(ASSETS)){ const rid='tf'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,170)); } }
  await new Promise(r=>setTimeout(r,6000));
  const TFS=[['1m',1],['5m',5],['15m',15]];
  const sigsByTF={}; for(const [lab] of TFS) sigsByTF[lab]=[];
  let amin=Infinity, amax=-Infinity;
  for(const id of Object.keys(ASSETS)){
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    for(const [lab,n] of TFS){ const series=resample(arr,n); const s=pbSignals(series); for(const x of s){ sigsByTF[lab].push(x); amin=Math.min(amin,x.from); amax=Math.max(amax,x.from); } }
  }
  const mytShift=8*3600*1000, mt=new Date(Date.now()+mytShift);
  const todayStart=Math.floor((Date.UTC(mt.getUTCFullYear(),mt.getUTCMonth(),mt.getUTCDate())-mytShift)/1000);
  const VIEWS = OFFSET_DAYS===0 ? [['TODAY',s=>s.from>=todayStart],['IN-SAMPLE',()=>true]] : [['OOS',()=>true]];
  const won=s=>(s.dir==='HIGHER')===(s.nextC>s.entryC);
  console.log(`\n=== 10x20 SIGNAL across TIMEFRAMES ${OFFSET_DAYS?`[OOS ${OFFSET_DAYS}d]`:''} · span ~${((amax-amin)/3600).toFixed(0)}h · breakeven 53.5% ===`);
  for(const [vlab,vf] of VIEWS){
    console.log(`\n----- ${vlab} -----`);
    console.log('timeframe | trades | raw WR | 95% CI    | vs BE');
    console.log('----------|--------|--------|-----------|------');
    for(const [lab] of TFS){ let W=0,L=0; for(const s of sigsByTF[lab]){ if(!vf(s))continue; if(s.nextC===s.entryC)continue; if(won(s))W++;else L++; }
      const r=wr(W,L);
      console.log(`${lab.padEnd(9)} | ${String(r.N).padStart(6)} | ${(r.N?r.pct.toFixed(1)+'%':'n/a').padStart(6)} | ±${r.ci.toFixed(1)}pts | ${(r.pct-53.5>=0?'+':'')}${(r.pct-53.5).toFixed(1)} ${r.N&&r.pct-r.ci>53.5?'✅':''}`); }
  }
  console.log(`\n(trades = W+L · ✅ = CI lower clears breakeven · 5m/15m = full-bucket resample of 1m)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
