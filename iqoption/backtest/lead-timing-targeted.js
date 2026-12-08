// LARGE-sample entry-timing test. Phase 1: find signals on 1-min history. Phase 2: fetch 1s candles around EACH
// signal to get real intra-candle prices, compute WR with entry filled T-{0,1,2,3,5}s before close (settle at next boundary).
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP', 1857:'XAUUSD', 2048:'AUS200', 2434:'USD/VND', 2435:'USD/NGN', 2431:'USD/SAR' };
const SEP=0.0003;
const BLOCKS=Number(process.env.BLOCKS||12);   // 1-min blocks (10h each) for signal discovery
const COMBO=process.env.COMBO||'live';
const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHist=(cl)=>{if(cl.length<35)return null;const e12=ema(cl,12),e26=ema(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=ema(ml,9);const i=cl.length-1;return ml[i]-sg[i];};
const psar=(H,L,AFs=0.02,AFt=0.02,AFm=0.20)=>{const n=H.length;if(n<2)return[];const s=new Array(n);let ep,af,t;s[0]=L[0];ep=H[0];af=AFs;t='UP';for(let i=1;i<n;i++){let ns=s[i-1]+af*(ep-s[i-1]);if(t==='UP'){ns=Math.min(ns,L[i-1],i>=2?L[i-2]:L[i-1]);if(L[i]<ns){t='DOWN';s[i]=ep;ep=L[i];af=AFs;}else{s[i]=ns;if(H[i]>ep){ep=H[i];af=Math.min(af+AFt,AFm);}}}else{ns=Math.max(ns,H[i-1],i>=2?H[i-2]:H[i-1]);if(H[i]>ns){t='UP';s[i]=ep;ep=H[i];af=AFs;}else{s[i]=ns;if(L[i]<ep){ep=L[i];af=Math.min(af+AFt,AFm);}}}}return s;};
function comboGate(dir,sig,prev,pp){const up=dir==='HIGHER';if(COMBO==='trend2')return up?(pp==='G'&&prev==='G'&&sig==='R'):(pp==='R'&&prev==='R'&&sig==='G');return up?(pp==='R'&&prev==='G'&&sig==='R'):(pp==='G'&&prev==='R'&&sig==='G');}
function sigDir(arr,i){
  if(i<60||i+1>=arr.length)return null;
  const ci=arr.slice(0,i+1).map(c=>c.c);const m10=sma(ci,10),m20=sma(ci,20);if(m10==null||m20==null)return null;
  const c=arr[i].c,o=arr[i].o,hi=arr[i].h,lo=arr[i].l;
  const stackD=m10<m20&&(m20-m10)/m20>SEP,stackU=m10>m20&&(m10-m20)/m20>SEP;let dir=null;
  if(stackD){if(c<m10&&hi>=m10)dir='LOWER';}else if(stackU){if(c>m10&&lo<=m10)dir='HIGHER';}
  if(!dir)return null;
  const H=arr.slice(0,i).map(x=>x.h),L=arr.slice(0,i).map(x=>x.l);if(H.length>=30){const s=psar(H,L);const sl=s[s.length-1];if(!(dir==='HIGHER'?c>sl:c<sl))return null;}
  const h=macdHist(ci);if(h!=null&&!(dir==='HIGHER'?h>0:h<0))return null;
  const col=k=>arr[k].c>arr[k].o?'G':(arr[k].c<arr[k].o?'R':'-');
  if(!comboGate(dir,col(i),col(i-1),col(i-2)))return null;return dir;
}
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages());const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page);await client.send('Network.enable');
  // generic candle collector keyed by request tag
  const sink={};const rm={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const tag=rm[p.request_id];if(tag==null)return;(sink[tag]=sink[tag]||[]).push(...p.msg.candles);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const send=(rid,body)=>page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body}});
  const now=Math.floor(Date.now()/1000);let rn=0;
  // PHASE 1: 1-min candles for signal discovery
  const minC={};for(const id in ASSETS)minC[id]=new Map();
  for(let k=0;k<BLOCKS;k++){const toK=now-k*36000;for(const id of Object.keys(ASSETS)){const rid='m'+(++rn);rm[rid]='MIN'+id+'_'+k;await send(rid,{active_id:Number(id),size:60,to:toK,count:600,only_closed:true});await new Promise(r=>setTimeout(r,120));}}
  await new Promise(r=>setTimeout(r,6000));
  for(const tag in sink){if(!tag.startsWith('MIN'))continue;const id=tag.slice(3).split('_')[0];for(const c of sink[tag])if(c.to-c.from===60)minC[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}
  // discover signals
  const signals=[];
  for(const id of Object.keys(ASSETS)){const arr=[...minC[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));for(let i=60;i<arr.length-1;i++){const dir=sigDir(arr,i);if(dir)signals.push({aid:Number(id),T:arr[i].from+60,dir});}}
  console.error(`phase1: ${signals.length} signals found`);
  // PHASE 2: targeted 1s fetch around each signal (to=T+120 -> covers [T-480, T+120])
  rn=0;for(let s=0;s<signals.length;s++){const sg=signals[s];const rid='s'+(++rn);rm[rid]='SEC'+s;await send(rid,{active_id:sg.aid,size:1,to:sg.T+120,count:600,only_closed:true});await new Promise(r=>setTimeout(r,110));}
  await new Promise(r=>setTimeout(r,9000));
  // build priceAt per signal and compute
  const LEADS=[0,1,2,3,5];const res={};LEADS.forEach(L=>res[L]={w:0,n:0});let used=0,nodata=0;
  // paired flips vs the 1s baseline: for each LEAD, count signals where outcome differs from entry@1s
  const flip={};LEADS.forEach(L=>flip[L]={LW:0,WL:0}); // LW = loss@1s -> win@L ; WL = win@1s -> loss@L
  for(let s=0;s<signals.length;s++){
    const raw=sink['SEC'+s];if(!raw||!raw.length){nodata++;continue;}
    const closeByTo=new Map();for(const c of raw)if(c.to-c.from===1)closeByTo.set(c.to,c.close);
    if(!closeByTo.size){nodata++;continue;}
    const tos=[...closeByTo.keys()].sort((a,b)=>a-b);
    const priceAt=t=>{if(closeByTo.has(t))return closeByTo.get(t);let lo=0,hi=tos.length-1,best=-1;while(lo<=hi){const m=(lo+hi)>>1;if(tos[m]<=t){best=m;lo=m+1;}else hi=m-1;}return best>=0?closeByTo.get(tos[best]):null;};
    const T=signals[s].T,dir=signals[s].dir;const settle=priceAt(T+60);if(settle==null){nodata++;continue;}
    used++;
    const outc={};
    for(const L of LEADS){const entry=priceAt(T-L);if(entry==null||entry===settle){outc[L]=null;continue;}const win=(dir==='HIGHER')===(settle>entry);outc[L]=win;res[L].n++;if(win)res[L].w++;}
    const base=outc[1];
    if(base!=null)for(const L of LEADS){if(outc[L]==null||L===1)continue;if(base===false&&outc[L]===true)flip[L].LW++;if(base===true&&outc[L]===false)flip[L].WL++;}
  }
  const wr=o=>o.n?(o.w/o.n*100).toFixed(1)+'%':'n/a';
  // McNemar two-sided p (normal approx) on discordant pairs
  const mcp=(a,b)=>{const nn=a+b;if(nn===0)return 1;const z=Math.abs(a-b)/Math.sqrt(nn);return (2*(1-(0.5*(1+erf(z/Math.SQRT2))))).toFixed(3);};
  function erf(x){const t=1/(1+0.3275911*Math.abs(x));const y=1-(((((1.061405429*t-1.453152027)*t)+1.421413741)*t-0.284496736)*t+0.254829592)*t*Math.exp(-x*x);return x>=0?y:-y;}
  console.log(`COMBO=${COMBO} · signals=${signals.length} · usable=${used} · no-1s-data=${nodata}\n`);
  console.log('entry timing       | trades | wins | WR     | 95% CI | vs 1s: L->W / W->L (McNemar p)');
  console.log('-------------------|--------|------|--------|--------|-------------------------------');
  const lbl={0:'AT close (0s)     ',1:'1s before (LIVE)  ',2:'2s before         ',3:'3s before         ',5:'5s before         '};
  for(const L of LEADS){const o=res[L];const ci=o.n?(1.96*Math.sqrt(0.25/o.n)*100).toFixed(1):'-';const f=L===1?'':`${flip[L].LW} / ${flip[L].WL}  (p=${mcp(flip[L].LW,flip[L].WL)})`;console.log(`${lbl[L]} | ${String(o.n).padStart(6)} | ${String(o.w).padStart(4)} | ${wr(o).padStart(6)} | ±${ci}   | ${f}`);}
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
