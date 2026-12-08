// PAPER TRADE on live-account candle data. Virtual balance $100 -> target $125. Follows the live bot exactly:
// 10x20 signal (multi-asset, best payout), L5 martingale, SEQ1 recovery (after a loss: same asset, SAME direction,
// every-other-candle until a win). Single ladder. No real orders. Stops at $125 (TARGET) or 5 losses (WIPE).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||18);
const START=Number(process.env.START_BAL||100), TARGET=Number(process.env.TARGET_BAL||125);
const UNIT=0.064,TIER=2.5,MULT=2.15,MAXLOSS=5,PB_SEP=0.0003;
const rc=x=>Math.round(x*100)/100, fc=x=>Math.floor(x*100)/100, baseStake=b=>rc(UNIT*Math.floor(b/TIER));
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
function sigMapOf(arr){ const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
  const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
  const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-')); const M=new Map();
  for(let i=60;i<arr.length-1;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
    const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
    let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
    if(!dir)continue; const s=col[i],p=col[i-1],pp=col[i-2];
    const sok=dir==='HIGHER'?s==='R':s==='G', pok=dir==='HIGHER'?p==='G':p==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
    if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
    M.set(arr[i].from, dir);
  } return M;
}
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand={}; for(const id of IDS)cand[id]=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cand[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let k=0;k<BLOCKS;k++){ const toK=Math.floor(Date.now()/1000)-k*36000; for(const id of IDS){ const rid='pt'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
    await new Promise(r=>setTimeout(r,150)); } }
  await new Promise(r=>setTimeout(r,6000));
  // build close map + signal map per asset
  const closeM={}, sigM={}; const allFrom=new Set();
  for(const id of IDS){ const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    closeM[id]=new Map(arr.map(c=>[c.from,c.c])); sigM[id]=arr.length>=70?sigMapOf(arr):new Map();
    for(const c of arr) allFrom.add(c.from);
  }
  const TS=[...allFrom].sort((a,b)=>a-b);
  const hhmm=t=>new Date(t*1000).toISOString().slice(5,16).replace('T',' ');
  // run one continuous paper session from TS[startIdx]
  function run(startIdx, log){
    let bal=START, ls=0, stake=baseStake(START), busyUntil=0, recA=null, recD=null, W=0,L=0, maxLS=0, taken=0, peak=START;
    for(let ti=startIdx; ti<TS.length; ti++){ const t=TS[ti]; if(t<busyUntil)continue;
      let id,dir;
      if(ls>0){ id=recA; dir=recD; if(closeM[id].get(t)==null||closeM[id].get(t+60)==null) continue; }
      else { let best=null; for(const aid of IDS){ const d=sigM[aid].get(t); if(!d)continue; const e=closeM[aid].get(t),n=closeM[aid].get(t+60); if(e==null||n==null)continue; if(!best||PAYOUT[aid]>best.pay) best={aid,d,pay:PAYOUT[aid]}; } if(!best)continue; id=best.aid; dir=d=best.d; }
      const e=closeM[id].get(t), n=closeM[id].get(t+60); if(e==null||n==null) continue;
      busyUntil=t+120; if(n===e) continue;
      let s=Math.min(stake,bal); if(s<=0){ if(log)log.push(`INSUFFICIENT`); return {res:'WIPE',bal:0,W,L,maxLS,taken,peak}; }
      taken++; const won=(dir==='HIGHER')===(n>e);
      if(won){ bal=rc(bal+s*PAYOUT[id]); W++; ls=0; recA=null; stake=baseStake(bal); if(log)log.push(`#${taken} ${hhmm(t)} ${ASSETS[id]} ${dir} $${s.toFixed(2)} WIN  → $${bal.toFixed(2)}`); if(bal>peak)peak=bal; if(bal>=TARGET) return {res:'TARGET',bal,W,L,maxLS,taken,peak}; }
      else { bal=rc(bal-s); L++; ls++; if(ls>maxLS)maxLS=ls; if(log)log.push(`#${taken} ${hhmm(t)} ${ASSETS[id]} ${dir} $${s.toFixed(2)} LOSS → $${bal.toFixed(2)} (ls ${ls}/5)`); if(ls>=MAXLOSS) return {res:'WIPE',bal:0,W,L,maxLS,taken,peak}; stake=(ls>=MAXLOSS-1)?fc(bal):rc(s*MULT); recA=id; recD=dir; }
    }
    return {res:'INCOMPLETE',bal,W,L,maxLS,taken,peak};
  }
  console.log(`\n=== PAPER TRADE $${START} → $${TARGET} · 10x20 · SEQ1 · L5 · live data ~${((TS[TS.length-1]-TS[0])/3600).toFixed(0)}h (${hhmm(TS[0])} .. ${hhmm(TS[TS.length-1])} UTC) ===\n`);
  const log=[]; const r=run(0,log);
  log.forEach(l=>console.log(l));
  console.log(`\nRESULT: ${r.res==='TARGET'?'✅ REACHED $'+TARGET:(r.res==='WIPE'?'🛑 WIPED to $0':'… ran out of data at $'+r.bal.toFixed(2))}`);
  console.log(`trades ${r.taken} · W:${r.W} L:${r.L} · WR ${r.W+r.L?(r.W/(r.W+r.L)*100).toFixed(0):0}% · max loss-streak ${r.maxLS}/5 · peak $${r.peak.toFixed(2)} · final $${r.bal.toFixed(2)}`);
  // robustness: run from many start points
  let tgt=0,wipe=0,inc=0,n=0;
  for(let si=0; si<TS.length-200; si+=30){ const rr=run(si,null); n++; if(rr.res==='TARGET')tgt++; else if(rr.res==='WIPE')wipe++; else inc++; }
  console.log(`\nROBUSTNESS (${n} different start points): reached $125 ${(tgt/n*100).toFixed(0)}% · wiped ${(wipe/n*100).toFixed(0)}% · ran-out ${(inc/n*100).toFixed(0)}%`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
