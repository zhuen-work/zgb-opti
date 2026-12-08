// Regime-gate scan on the CURRENT LIVE 10x20 signal (not the bare PSAR base).
// Base = evalAssetPB 10x20: stack m10<m20 + sep>0.0003 + MA60 trend gate + MA10/9 touch + UNION combo + PSAR + MACD.
// Then bucket those signals by ATR volatility (terciles, base is sparse) and MTF 5m/15m alignment. today/IS/OOS.
// Q: does any vol band or HTF-alignment lift the 10x20 WR above the 53.5% breakeven, both windows?
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const BLOCKS = Number(process.env.BLOCKS || 12), OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);
const PB_SEP = 0.0003;
const rollingSMA = (a,n) => { const o=new Array(a.length).fill(null); let s=0; for(let i=0;i<a.length;i++){ s+=a[i]; if(i>=n)s-=a[i-n]; if(i>=n-1)o[i]=s/n; } return o; };
const emaArr = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
const macdHistArr = (cl) => { const e12=emaArr(cl,12),e26=emaArr(cl,26); const ml=cl.map((_,i)=>e12[i]-e26[i]); const sg=emaArr(ml,9); return cl.map((_,i)=> cl.length<35?null:ml[i]-sg[i]); };
function psarSar(highs, lows, AFs=0.02, AFp=0.02, AFm=0.20){
  const n=highs.length; const sar=new Array(n).fill(null); if(n<2) return sar; let ep,af,t,s; s=lows[0];ep=highs[0];af=AFs;t='UP'; sar[0]=s;
  for(let i=1;i<n;i++){ let ns=s+af*(ep-s);
    if(t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if(lows[i]<ns){t='DOWN';s=ep;ep=lows[i];af=AFs;}else{s=ns;if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFp,AFm);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if(highs[i]>ns){t='UP';s=ep;ep=highs[i];af=AFs;}else{s=ns;if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFp,AFm);}} }
    sar[i]=s; }
  return sar;
}
const smaAt=(a,i,n)=>{ if(i<n-1) return null; let s=0; for(let k=i-n+1;k<=i;k++){ if(a[k]==null)return null; s+=a[k]; } return s/n; };
const mytShift=8*3600*1000;
function row(label,W,L){ const N=W+L, wr=N?W/N*100:0, ci=N?1.96*Math.sqrt(0.25/N)*100:0; return `${label.padEnd(22)} | ${String(N).padStart(6)} | ${(N?wr.toFixed(1)+'%':'n/a').padStart(6)} | ±${(N?ci.toFixed(1):'--')}pts | ${(wr-53.5>=0?'+':'')}${(wr-53.5).toFixed(1)} ${N&&wr-ci>53.5?'✅':''}`; }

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
  for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of Object.keys(ASSETS)){ const rid='rx'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,6000));

  const sigs=[]; let amin=Infinity, amax=-Infinity, totalBase=0;
  for(const id of Object.keys(ASSETS)){
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<120) continue;
    const cl=arr.map(c=>c.c), hi=arr.map(c=>c.h), lo=arr.map(c=>c.l);
    const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60);
    const hist=macdHistArr(cl), sar=psarSar(hi,lo);
    const col=arr.map(c=> c.c>c.o?'G':(c.c<c.o?'R':'-'));
    const tr=arr.map((c,i)=> i===0?c.h-c.l:Math.max(c.h-c.l,Math.abs(c.h-arr[i-1].c),Math.abs(c.l-arr[i-1].c)));
    function htfMap(sec){ const bk=new Map(); for(const c of arr) bk.set(Math.floor(c.from/sec)*sec,c.c); const f=[...bk.keys()].sort((a,b)=>a-b); const cs=f.map(x=>bk.get(x)); const tm=new Map(); for(let j=0;j<f.length;j++){ const ma=smaAt(cs,j,20); tm.set(f[j], ma==null?null:(cs[j]>ma?'UP':'DOWN')); } return tm; }
    const h5=htfMap(300), h15=htfMap(900);
    for(let i=60;i<arr.length-1;i++){
      if(m9[i]==null||m10[i]==null||m20[i]==null||m60[i]==null) continue;
      const c=cl[i],o=arr[i].o,h=hi[i],l=lo[i];
      const sepD=(m20[i]-m10[i])/m20[i]>PB_SEP, sepU=(m10[i]-m20[i])/m20[i]>PB_SEP;
      const stackDown=m10[i]<m20[i]&&sepD&&m20[i]<m60[i], stackUp=m10[i]>m20[i]&&sepU&&m20[i]>m60[i];
      let dir=null;
      if(stackDown){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; }
      else if(stackUp){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
      if(!dir) continue;
      const sig=col[i], prev=col[i-1], pp=col[i-2];                       // UNION combo
      const sigOK=dir==='HIGHER'?sig==='R':sig==='G', prevOK=dir==='HIGHER'?prev==='G':prev==='R', ppOK=(pp==='G'||pp==='R');
      if(!(sigOK&&prevOK&&ppOK)) continue;
      if(sar[i-1]!=null && !(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1])) continue;   // PSAR
      if(hist[i]!=null && !(dir==='HIGHER'?hist[i]>0:hist[i]<0)) continue;       // MACD
      totalBase++;
      let atr=0; for(let k=i-13;k<=i;k++) atr+=tr[k]; atr/=14; const atrp=atr/c;
      const dirTrend=dir==='LOWER'?'DOWN':'UP';
      const p5=h5.get(Math.floor(arr[i].from/300)*300-300)||null, p15=h15.get(Math.floor(arr[i].from/900)*900-900)||null;
      sigs.push({from:arr[i].from,dir,entryC:c,nextC:cl[i+1],atrp, a5:p5==null?null:(p5===dirTrend), a15:p15==null?null:(p15===dirTrend)});
      amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
    }
  }
  const mt=new Date(Date.now()+mytShift); const todayStart=Math.floor((Date.UTC(mt.getUTCFullYear(),mt.getUTCMonth(),mt.getUTCDate())-mytShift)/1000);
  const VIEWS = OFFSET_DAYS===0 ? [['TODAY (MYT)',s=>s.from>=todayStart],[`IN-SAMPLE ~${((amax-amin)/3600).toFixed(0)}h`,()=>true]] : [[`OOS ~${((amax-amin)/3600).toFixed(0)}h`,()=>true]];
  const won=s=>(s.dir==='HIGHER')===(s.nextC>s.entryC);
  console.log(`\n=== REGIME SCAN on LIVE 10x20 signal ${OFFSET_DAYS?`[OOS ${OFFSET_DAYS}d]`:''} · base signals ${totalBase} · breakeven 53.5% ===`);
  for(const [vlabel,vfilt] of VIEWS){
    const view=sigs.filter(s=>vfilt(s)&&s.nextC!==s.entryC);
    let aW=0,aL=0; for(const s of view){ if(won(s))aW++;else aL++; }
    console.log(`\n----- ${vlabel} -----`);
    console.log('            '+row('ALL (no gate)',aW,aL).replace('ALL','baseline ALL'));
    const atrs=view.map(s=>s.atrp).sort((a,b)=>a-b); const c1=atrs[Math.floor(atrs.length/3)]||0, c2=atrs[Math.floor(2*atrs.length/3)]||0;
    const T=[[0,0],[0,0],[0,0]]; for(const s of view){ const b=s.atrp<=c1?0:s.atrp<=c2?1:2; if(won(s))T[b][0]++;else T[b][1]++; }
    console.log(`[ATR band]  bucket           | trades | raw WR | 95% CI    | vs BE`);
    console.log(`            -----------------|--------|--------|-----------|------`);
    ['T1 low vol','T2 mid','T3 high vol'].forEach((nm,b)=> console.log('            '+row(nm,T[b][0],T[b][1])));
    const bk={a5:[0,0],x5:[0,0],a15:[0,0],x15:[0,0],aB:[0,0],xB:[0,0]};
    for(const s of view){ const w=won(s)?0:1; if(s.a5===true)bk.a5[w]++; if(s.a5===false)bk.x5[w]++; if(s.a15===true)bk.a15[w]++; if(s.a15===false)bk.x15[w]++; if(s.a5===true&&s.a15===true)bk.aB[w]++; if(s.a5===false&&s.a15===false)bk.xB[w]++; }
    console.log(`[MTF align] bucket           | trades | raw WR | 95% CI    | vs BE`);
    console.log(`            -----------------|--------|--------|-----------|------`);
    [['aligned 5m',bk.a5],['against 5m',bk.x5],['aligned 15m',bk.a15],['against 15m',bk.x15],['aligned BOTH',bk.aB],['against BOTH',bk.xB]].forEach(([l,d])=> console.log('            '+row(l,d[0],d[1])));
  }
  console.log(`\n(trades = W+L · ✅ = CI lower clears BE · live 10x20 blended WR ~50%)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
