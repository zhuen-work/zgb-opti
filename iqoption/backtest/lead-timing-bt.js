// Does entering 2s or 3s before candle close (instead of 1s) change WR? Uses 1-SECOND candles to get real intra-candle prices.
// Signals detected on 1-min candles (10x20 stack + MA10 touch + combo + PSAR + MACD, same as live).
// For each signal at candle [Fj, Fj+60): entry filled at (Fj+60 - LEAD) sec, option settles at Fj+120 (next boundary).
// Compares LEAD = 0(close),1,2,3,5 sec. Read-only (CDP fetch + local compare).
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP', 1857:'XAUUSD', 2048:'AUS200', 2434:'USD/VND' };
const SEP = 0.0003;
const BLOCKS_1S = Number(process.env.BLOCKS_1S || 30);   // 1s blocks per asset (each = 10 min). 30 = ~5h
const COMBO = process.env.COMBO || 'live';
const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHist=(cl)=>{if(cl.length<35)return null;const e12=ema(cl,12),e26=ema(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=ema(ml,9);const i=cl.length-1;return ml[i]-sg[i];};
const psar=(H,L,AFs=0.02,AFt=0.02,AFm=0.20)=>{const n=H.length;if(n<2)return[];const s=new Array(n);let ep,af,t;s[0]=L[0];ep=H[0];af=AFs;t='UP';for(let i=1;i<n;i++){let ns=s[i-1]+af*(ep-s[i-1]);if(t==='UP'){ns=Math.min(ns,L[i-1],i>=2?L[i-2]:L[i-1]);if(L[i]<ns){t='DOWN';s[i]=ep;ep=L[i];af=AFs;}else{s[i]=ns;if(H[i]>ep){ep=H[i];af=Math.min(af+AFt,AFm);}}}else{ns=Math.max(ns,H[i-1],i>=2?H[i-2]:H[i-1]);if(H[i]>ns){t='UP';s[i]=ep;ep=H[i];af=AFs;}else{s[i]=ns;if(L[i]<ep){ep=L[i];af=Math.min(af+AFt,AFm);}}}}return s;};
function comboGate(dir,sig,prev,pp){const up=dir==='HIGHER';if(COMBO==='trend2')return up?(pp==='G'&&prev==='G'&&sig==='R'):(pp==='R'&&prev==='R'&&sig==='G');return up?(pp==='R'&&prev==='G'&&sig==='R'):(pp==='G'&&prev==='R'&&sig==='G');}
function sigDir(arr,i){
  if(i<60||i+1>=arr.length)return null;
  const ci=arr.slice(0,i+1).map(c=>c.c);
  const m10=sma(ci,10),m20=sma(ci,20);if(m10==null||m20==null)return null;
  const c=arr[i].c,o=arr[i].o,hi=arr[i].h,lo=arr[i].l;
  const sepD=(m20-m10)/m20>SEP,sepU=(m10-m20)/m20>SEP;
  const stackD=m10<m20&&sepD,stackU=m10>m20&&sepU;
  let dir=null;
  if(stackD){if(c<m10&&hi>=m10)dir='LOWER';}else if(stackU){if(c>m10&&lo<=m10)dir='HIGHER';}
  if(!dir)return null;
  const H=arr.slice(0,i).map(x=>x.h),L=arr.slice(0,i).map(x=>x.l);
  if(H.length>=30){const s=psar(H,L);const sl=s[s.length-1];if(!(dir==='HIGHER'?c>sl:c<sl))return null;}
  const h=macdHist(ci);if(h!=null&&!(dir==='HIGHER'?h>0:h<0))return null;
  const col=k=>arr[k].c>arr[k].o?'G':(arr[k].c<arr[k].o?'R':'-');
  if(!comboGate(dir,col(i),col(i-1),col(i-2)))return null;
  return dir;
}
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages());const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page);await client.send('Network.enable');
  const sec={};for(const id in ASSETS)sec[id]=new Map();const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!sec[id])return;for(const c of p.msg.candles)if(c.to-c.from===1)sec[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const now=Math.floor(Date.now()/1000);let rn=0;
  for(let k=0;k<BLOCKS_1S;k++){const toK=now-k*600;for(const id of Object.keys(ASSETS)){const rid='l'+id+'-'+(++rn);reqMap[rid]=Number(id);await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:1,to:toK,count:600,only_closed:true}}});await new Promise(r=>setTimeout(r,140));}}
  await new Promise(r=>setTimeout(r,6000));
  const LEADS=[0,1,2,3,5];const res={};LEADS.forEach(L=>res[L]={w:0,n:0});
  let totalSig=0, baseFlips=0;
  let spanMin=0;
  for(const id of Object.keys(ASSETS)){
    const s1=sec[id];if(!s1.size)continue;
    const secArr=[...s1.entries()].sort((a,b)=>a[0]-b[0]);
    const tmin=secArr[0][0],tmax=secArr[secArr.length-1][0];spanMin+=(tmax-tmin)/60;
    // price at time t = close of the 1s candle covering [t-1,t); fall back to most recent <= t
    const closeByTo=new Map();for(const[from,c]of secArr)closeByTo.set(from+1,c.c);
    const tosSorted=[...closeByTo.keys()].sort((a,b)=>a-b);
    const priceAt=t=>{ if(closeByTo.has(t))return closeByTo.get(t); // exact
      // nearest <= t
      let lo=0,hi=tosSorted.length-1,best=-1;while(lo<=hi){const m=(lo+hi)>>1;if(tosSorted[m]<=t){best=m;lo=m+1;}else hi=m-1;}return best>=0?closeByTo.get(tosSorted[best]):null; };
    // build 1-min candles by aggregating 1s
    const minMap=new Map();
    for(const[from,c]of secArr){const m=Math.floor(from/60)*60;let mm=minMap.get(m);if(!mm){mm={from:m,o:c.o,h:c.h,l:c.l,c:c.c,last:from};minMap.set(m,mm);}else{mm.h=Math.max(mm.h,c.h);mm.l=Math.min(mm.l,c.l);if(from>mm.last){mm.c=c.c;mm.last=from;}if(from<mm.from+0){}}}
    const mins=[...minMap.values()].sort((a,b)=>a.from-b.from);
    for(let i=60;i<mins.length-1;i++){
      const dir=sigDir(mins,i);if(!dir)continue;
      const T=mins[i].from+60;              // candle close boundary
      const settle=priceAt(T+60);if(settle==null)continue;  // expiry = next boundary
      totalSig++;
      let baseWin=null;
      for(const L of LEADS){ const entry=priceAt(T-L); if(entry==null)continue; if(settle===entry)continue; const win=(dir==='HIGHER')===(settle>entry); res[L].n++; if(win)res[L].w++; if(L===1)baseWin=win; }
    }
  }
  const wr=o=>o.n?(o.w/o.n*100).toFixed(1)+'%':'n/a';
  console.log(`COMBO=${COMBO} · 1s-resolution · ~${(spanMin).toFixed(0)} asset-min of data · signals: ${totalSig}\n`);
  console.log('entry timing       | trades | wins | WR');
  console.log('-------------------|--------|------|------');
  const lbl={0:'AT close (0s)     ',1:'1s before (LIVE)  ',2:'2s before         ',3:'3s before         ',5:'5s before         '};
  for(const L of LEADS){const o=res[L];console.log(`${lbl[L]} | ${String(o.n).padStart(6)} | ${String(o.w).padStart(4)} | ${wr(o)}`);}
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
