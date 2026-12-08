// DEFINITIVE entry-timing test: models BOTH the earlier DECISION (signal re-detected on the forming candle's
// reconstructed state at T-LEAD using 1s data) AND the earlier FILL (entry price at T-LEAD). For combos live/trend2/union.
// Phase 1: discover candidate signals on 1-min history (complete candle). Phase 2: 1s fetch around each; re-detect at each LEAD.
// Limitation: only re-evaluates candles that were signals on the COMPLETE candle — does not surface brand-new signals that
//   appear only at T-LEAD. So this answers "do our current signals survive + keep their edge when decided/filled earlier?"
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP', 1857:'XAUUSD', 2048:'AUS200', 2434:'USD/VND', 2435:'USD/NGN', 2431:'USD/SAR' };
const SEP=0.0003;
const BLOCKS=Number(process.env.BLOCKS||20);
const LEADS=[1,3,5];
const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHist=(cl)=>{if(cl.length<35)return null;const e12=ema(cl,12),e26=ema(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=ema(ml,9);const i=cl.length-1;return ml[i]-sg[i];};
const psar=(H,L,AFs=0.02,AFt=0.02,AFm=0.20)=>{const n=H.length;if(n<2)return[];const s=new Array(n);let ep,af,t;s[0]=L[0];ep=H[0];af=AFs;t='UP';for(let i=1;i<n;i++){let ns=s[i-1]+af*(ep-s[i-1]);if(t==='UP'){ns=Math.min(ns,L[i-1],i>=2?L[i-2]:L[i-1]);if(L[i]<ns){t='DOWN';s[i]=ep;ep=L[i];af=AFs;}else{s[i]=ns;if(H[i]>ep){ep=H[i];af=Math.min(af+AFt,AFm);}}}else{ns=Math.max(ns,H[i-1],i>=2?H[i-2]:H[i-1]);if(H[i]>ns){t='UP';s[i]=ep;ep=H[i];af=AFs;}else{s[i]=ns;if(L[i]<ep){ep=L[i];af=Math.min(af+AFt,AFm);}}}}return s;};
const colOf=k=>k.c>k.o?'G':(k.c<k.o?'R':'-');
function gate(combo,dir,sig,prev,pp){const up=dir==='HIGHER';
  const live=up?(pp==='R'&&prev==='G'&&sig==='R'):(pp==='G'&&prev==='R'&&sig==='G');
  const tr=up?(pp==='G'&&prev==='G'&&sig==='R'):(pp==='R'&&prev==='R'&&sig==='G');
  if(combo==='live')return live; if(combo==='trend2')return tr; return live||tr; }
// base detection (stack+touch+psar+macd) using closed candles arr[0..i-1] and a forming candle `f` for index i.
function baseDetect(arr,i,f){
  const closed=arr.slice(0,i).map(c=>c.c);
  const pr=[...closed,f.c]; const m10=sma(pr,10),m20=sma(pr,20); if(m10==null||m20==null)return null;
  const c=f.c,hi=f.h,lo=f.l;
  const stackD=m10<m20&&(m20-m10)/m20>SEP, stackU=m10>m20&&(m10-m20)/m20>SEP; let dir=null;
  if(stackD){if(c<m10&&hi>=m10)dir='LOWER';}else if(stackU){if(c>m10&&lo<=m10)dir='HIGHER';}
  if(!dir)return null;
  const H=arr.slice(0,i).map(x=>x.h),L=arr.slice(0,i).map(x=>x.l); if(H.length>=30){const s=psar(H,L);const sl=s[s.length-1];if(!(dir==='HIGHER'?c>sl:c<sl))return null;}
  const h=macdHist(pr); if(h!=null&&!(dir==='HIGHER'?h>0:h<0))return null;
  return { dir, sig:colOf(f), prev:colOf(arr[i-1]), pp:colOf(arr[i-2]) };
}
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages());const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page);await client.send('Network.enable');
  const sink={};const rm={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const tag=rm[p.request_id];if(tag==null)return;(sink[tag]=sink[tag]||[]).push(...p.msg.candles);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const send=(rid,body)=>page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body}});
  const now=Math.floor(Date.now()/1000);let rn=0;
  // PHASE 1: 1-min candles
  const minC={};for(const id in ASSETS)minC[id]=new Map();
  for(let k=0;k<BLOCKS;k++){const toK=now-k*36000;for(const id of Object.keys(ASSETS)){const rid='m'+(++rn);rm[rid]='MIN'+id+'_'+k;await send(rid,{active_id:Number(id),size:60,to:toK,count:600,only_closed:true});await new Promise(r=>setTimeout(r,120));}}
  await new Promise(r=>setTimeout(r,6000));
  const arrs={};
  for(const tag in sink){if(!tag.startsWith('MIN'))continue;const id=tag.slice(3).split('_')[0];for(const c of sink[tag])if(c.to-c.from===60)minC[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}
  for(const id of Object.keys(ASSETS))arrs[id]=[...minC[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
  // discover signals on COMPLETE candle (any combo could use it -> use base detect with the complete candle as forming)
  const sigs=[];
  for(const id of Object.keys(ASSETS)){const arr=arrs[id];for(let i=60;i<arr.length-1;i++){const base=baseDetect(arr,i,arr[i]);if(base)sigs.push({id,i,T:arr[i].from+60});}}
  console.error(`phase1: ${sigs.length} base signals`);
  // PHASE 2: 1s around each
  rn=0;for(let s=0;s<sigs.length;s++){const rid='s'+(++rn);rm[rid]='SEC'+s;await send(rid,{active_id:Number(sigs[s].id),size:1,to:sigs[s].T+120,count:600,only_closed:true});await new Promise(r=>setTimeout(r,105));}
  await new Promise(r=>setTimeout(r,9000));
  const COMBOS=['live','trend2','union'];
  // result[half][combo][lead] = {w,n}
  const mk=()=>{const o={};for(const c of COMBOS){o[c]={};for(const L of LEADS)o[c][L]={w:0,n:0};}return o;};
  const R={all:mk(),h1:mk(),h2:mk()};
  const half=sigs.length/2;
  for(let s=0;s<sigs.length;s++){
    const raw=sink['SEC'+s];if(!raw||!raw.length)continue;
    const sc=raw.filter(c=>c.to-c.from===1).map(c=>({from:c.from,o:c.open,h:c.max,l:c.min,c:c.close})).sort((a,b)=>a.from-b.from);
    if(!sc.length)continue;
    const closeByTo=new Map();for(const c of sc)closeByTo.set(c.from+1,c.c);
    const tos=[...closeByTo.keys()].sort((a,b)=>a-b);
    const priceAt=t=>{if(closeByTo.has(t))return closeByTo.get(t);let lo=0,hi=tos.length-1,bb=-1;while(lo<=hi){const m=(lo+hi)>>1;if(tos[m]<=t){bb=m;lo=m+1;}else hi=m-1;}return bb>=0?closeByTo.get(tos[bb]):null;};
    const {id,i,T}=sigs[s];const arr=arrs[id];const Fi=arr[i].from;
    const settle=priceAt(T+60);if(settle==null)continue;
    const buckets=[R.all, s<half?R.h1:R.h2];
    for(const L of LEADS){
      const D=T-L;  // decision+entry time
      // forming candle state at D from 1s in [Fi, D]
      const seg=sc.filter(c=>c.from>=Fi&&c.from<=D); if(seg.length<3)continue;
      const f={o:seg[0].o,h:Math.max(...seg.map(x=>x.h)),l:Math.min(...seg.map(x=>x.l)),c:seg[seg.length-1].c};
      const base=baseDetect(arr,i,f); if(!base)continue;       // signal must still fire at T-L
      const entry=priceAt(D); if(entry==null||entry===settle)continue;
      const win=(base.dir==='HIGHER')===(settle>entry);
      for(const combo of COMBOS){ if(!gate(combo,base.dir,base.sig,base.prev,base.pp))continue; for(const bk of buckets){bk[combo][L].w+=win?1:0;bk[combo][L].n++;} }
    }
  }
  const wr=o=>o.n?(o.w/o.n*100).toFixed(1)+'%':'n/a';
  const ci=o=>o.n?(1.96*Math.sqrt(0.25/o.n)*100).toFixed(1):'-';
  function show(title,bk){ console.log(`\n=== ${title} ===`); console.log('combo  | lead | signals | WR     | 95%CI'); console.log('-------|------|---------|--------|------');
    for(const combo of COMBOS){for(const L of LEADS){const o=bk[combo][L];console.log(`${combo.padEnd(6)} | ${('-'+L+'s').padStart(4)} | ${String(o.n).padStart(7)} | ${wr(o).padStart(6)} | ±${ci(o)}`);}} }
  console.log(`base signals=${sigs.length} · LEADS model BOTH detection-at-T-L and fill-at-T-L · breakeven 53.5%`);
  show('FULL SAMPLE', R.all);
  show('OUT-OF-SAMPLE half 1 (older)', R.h1);
  show('OUT-OF-SAMPLE half 2 (newer)', R.h2);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
