// SMA vs EMA vs WMA for the strategy's MAs (m8/m9/m10/m20/m60 used in stack + MA60 gate + MA10/9 touch + separation).
// MACD keeps its own EMAs (standard). Full current strategy + union combo + PSAR. Reports WR per MA type over the window.
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP', 1857:'XAUUSD', 2048:'AUS200', 2434:'USD/VND', 2435:'USD/NGN', 2431:'USD/SAR' };
const SEP = 0.0003;
const BLOCKS = Number(process.env.BLOCKS || 8);
const WIN_START = Number(process.env.WIN_START || 0);
const WIN_END   = Number(process.env.WIN_END   || 0);
// MA last-value functions (value using data up to the end of the passed slice)
const smaLast=(a,n)=>{if(a.length<n)return null;let s=0;for(let i=a.length-n;i<a.length;i++)s+=a[i];return s/n;};
const wmaLast=(a,n)=>{if(a.length<n)return null;let s=0,wsum=0;for(let k=0;k<n;k++){const w=k+1;s+=a[a.length-n+k]*w;wsum+=w;}return s/wsum;};
const emaLast=(a,n)=>{if(a.length<n)return null;const k=2/(n+1);let e=a[0];for(let i=1;i<a.length;i++)e=a[i]*k+e*(1-k);return e;};
const MAFN={SMA:smaLast,EMA:emaLast,WMA:wmaLast};
// MACD always standard EMA-based
const ema=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHist=(cl)=>{if(cl.length<35)return null;const e12=ema(cl,12),e26=ema(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=ema(ml,9);const i=cl.length-1;return ml[i]-sg[i];};
const psar=(H,L,AFs=0.02,AFt=0.02,AFm=0.20)=>{const n=H.length;if(n<2)return[];const s=new Array(n);let ep,af,t;s[0]=L[0];ep=H[0];af=AFs;t='UP';for(let i=1;i<n;i++){let ns=s[i-1]+af*(ep-s[i-1]);if(t==='UP'){ns=Math.min(ns,L[i-1],i>=2?L[i-2]:L[i-1]);if(L[i]<ns){t='DOWN';s[i]=ep;ep=L[i];af=AFs;}else{s[i]=ns;if(H[i]>ep){ep=H[i];af=Math.min(af+AFt,AFm);}}}else{ns=Math.max(ns,H[i-1],i>=2?H[i-2]:H[i-1]);if(H[i]>ns){t='UP';s[i]=ep;ep=H[i];af=AFs;}else{s[i]=ns;if(L[i]<ep){ep=L[i];af=Math.min(af+AFt,AFm);}}}}return s;};
const colOf=k=>k.c>k.o?'G':(k.c<k.o?'R':'-');
function unionGate(dir,sig,prev,pp){const up=dir==='HIGHER';const live=up?(pp==='R'&&prev==='G'&&sig==='R'):(pp==='G'&&prev==='R'&&sig==='G');const tr=up?(pp==='G'&&prev==='G'&&sig==='R'):(pp==='R'&&prev==='R'&&sig==='G');return live||tr;}
// f = {m10,m9,m20,m60} MA functions (lets us mix types, e.g. WMA10 only)
function detect(arr,i,f){
  if(i<60||i+1>=arr.length)return null;
  const ci=arr.slice(0,i+1).map(c=>c.c);
  const m9=f.m9(ci,9),m10=f.m10(ci,10),m20=f.m20(ci,20),m60=f.m60(ci,60);
  if(m9==null||m10==null||m20==null||m60==null)return null;
  const c=arr[i].c,hi=arr[i].h,lo=arr[i].l;
  const sepD=(m20-m10)/m20>SEP, sepU=(m10-m20)/m20>SEP;
  const stackD=m10<m20&&sepD&&m20<m60, stackU=m10>m20&&sepU&&m20>m60;
  let dir=null;
  if(stackD){ if(c<m10&&hi>=m10)dir='LOWER'; else if(c<m9&&hi>=m9)dir='LOWER'; }   // MA10/9 touch
  else if(stackU){ if(c>m10&&lo<=m10)dir='HIGHER'; else if(c>m9&&lo<=m9)dir='HIGHER'; }
  if(!dir)return null;
  const H=arr.slice(0,i).map(x=>x.h),L=arr.slice(0,i).map(x=>x.l);if(H.length>=30){const s=psar(H,L);const sl=s[s.length-1];if(!(dir==='HIGHER'?c>sl:c<sl))return null;}
  const h=macdHist(ci);if(h!=null&&!(dir==='HIGHER'?h>0:h<0))return null;
  if(!unionGate(dir,colOf(arr[i]),colOf(arr[i-1]),colOf(arr[i-2])))return null;
  return { dir };
}
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages());const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page);await client.send('Network.enable');
  const cand={};for(const id in ASSETS)cand[id]=new Map();const rm={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=rm[p.request_id];if(!id||!cand[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const now=Math.floor(Date.now()/1000);let rn=0;
  for(let k=0;k<BLOCKS;k++){const toK=now-k*36000;for(const id of Object.keys(ASSETS)){const rid='y'+id+'-'+(++rn);rm[rid]=Number(id);await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});await new Promise(r=>setTimeout(r,150));}}
  await new Promise(r=>setTimeout(r,6000));
  const arrs={};for(const id of Object.keys(ASSETS))arrs[id]=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
  const S=smaLast,E=emaLast,W=wmaLast;
  const CFG={
    'SMA (current)' : {m10:S,m9:S,m20:S,m60:S},
    'WMA10 only'    : {m10:W,m9:S,m20:S,m60:S},   // only the 10-period is WMA
    'WMA10+9 touch' : {m10:W,m9:W,m20:S,m60:S},   // both touch MAs WMA, stack/gate SMA
    'WMA all'       : {m10:W,m9:W,m20:W,m60:W},
    'EMA all'       : {m10:E,m9:E,m20:E,m60:E},
  };
  const res={}; for(const k in CFG)res[k]={W:0,L:0}; let tmin=Infinity,tmax=-Infinity;
  for(const id of Object.keys(ASSETS)){const arr=arrs[id];
    for(let i=60;i<arr.length-1;i++){
      if(WIN_START&&arr[i].from<WIN_START)continue; if(WIN_END&&arr[i].from>WIN_END)continue; if(arr[i+1].c===arr[i].c)continue;
      tmin=Math.min(tmin,arr[i].from);tmax=Math.max(tmax,arr[i].from);
      for(const k in CFG){ const s=detect(arr,i,CFG[k]); if(!s)continue; const win=(s.dir==='HIGHER')===(arr[i+1].c>arr[i].c); res[k][win?'W':'L']++; }
    }
  }
  const wr=(W,L)=>{const n=W+L;return n?(W/n*100).toFixed(1)+'%':'n/a';};
  console.log(`window: ${new Date((WIN_START||tmin)*1000).toISOString()} .. ${new Date((WIN_END||tmax)*1000).toISOString()}  · MA10/9 touch · union · MACD(EMA fixed)\n`);
  console.log('config          | signals | W   | L   | WR');
  console.log('----------------|---------|-----|-----|------');
  for(const k in CFG){const o=res[k];console.log(`${k.padEnd(15)} | ${String(o.W+o.L).padStart(7)} | ${String(o.W).padStart(3)} | ${String(o.L).padStart(3)} | ${wr(o.W,o.L)}`);}
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
