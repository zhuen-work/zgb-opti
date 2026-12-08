// CURRENT-config wipe-rate: union combo + MA10-only + LEAD=5. Discovers union signals on 1-min, fetches 1s around each,
// re-detects at T-5 (forming state) and fills at T-5, then runs the L5 martingale multi-window sim. Compares vs close-to-close.
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP', 1857:'XAUUSD', 2048:'AUS200', 2434:'USD/VND', 2435:'USD/NGN', 2431:'USD/SAR' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const SEP=0.0003;
const BLOCKS=Number(process.env.BLOCKS||12);
const WIN_MIN=Number(process.env.WIN_MIN||300), STEP_MIN=Number(process.env.STEP_MIN||60);
const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHist=(cl)=>{if(cl.length<35)return null;const e12=ema(cl,12),e26=ema(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=ema(ml,9);const i=cl.length-1;return ml[i]-sg[i];};
const psar=(H,L,AFs=0.02,AFt=0.02,AFm=0.20)=>{const n=H.length;if(n<2)return[];const s=new Array(n);let ep,af,t;s[0]=L[0];ep=H[0];af=AFs;t='UP';for(let i=1;i<n;i++){let ns=s[i-1]+af*(ep-s[i-1]);if(t==='UP'){ns=Math.min(ns,L[i-1],i>=2?L[i-2]:L[i-1]);if(L[i]<ns){t='DOWN';s[i]=ep;ep=L[i];af=AFs;}else{s[i]=ns;if(H[i]>ep){ep=H[i];af=Math.min(af+AFt,AFm);}}}else{ns=Math.max(ns,H[i-1],i>=2?H[i-2]:H[i-1]);if(H[i]>ns){t='UP';s[i]=ep;ep=H[i];af=AFs;}else{s[i]=ns;if(L[i]<ep){ep=L[i];af=Math.min(af+AFt,AFm);}}}}return s;};
const colOf=k=>k.c>k.o?'G':(k.c<k.o?'R':'-');
function unionGate(dir,sig,prev,pp){const up=dir==='HIGHER';const live=up?(pp==='R'&&prev==='G'&&sig==='R'):(pp==='G'&&prev==='R'&&sig==='G');const tr=up?(pp==='G'&&prev==='G'&&sig==='R'):(pp==='R'&&prev==='R'&&sig==='G');return live||tr;}
function detect(arr,i,f){
  const closed=arr.slice(0,i).map(c=>c.c);const pr=[...closed,f.c];const m10=sma(pr,10),m20=sma(pr,20);if(m10==null||m20==null)return null;
  const c=f.c,hi=f.h,lo=f.l;const stackD=m10<m20&&(m20-m10)/m20>SEP,stackU=m10>m20&&(m10-m20)/m20>SEP;let dir=null;
  if(stackD){if(c<m10&&hi>=m10)dir='LOWER';}else if(stackU){if(c>m10&&lo<=m10)dir='HIGHER';}
  if(!dir)return null;
  const H=arr.slice(0,i).map(x=>x.h),L=arr.slice(0,i).map(x=>x.l);if(H.length>=30){const s=psar(H,L);const sl=s[s.length-1];if(!(dir==='HIGHER'?c>sl:c<sl))return null;}
  const h=macdHist(pr);if(h!=null&&!(dir==='HIGHER'?h>0:h<0))return null;
  if(!unionGate(dir,colOf(f),colOf(arr[i-1]),colOf(arr[i-2])))return null;
  return dir;
}
// L5 martingale sim on a time-ordered list of {from,id,dir,win}
const UNIT=0.064,TIER=2.5,MULT=2.15,MAXLOSS=5,MAXWINS=5,DIR_LIMIT=3;
const rc=x=>Math.round(x*100)/100,fc=x=>Math.floor(x*100)/100;const base=b=>rc(UNIT*Math.floor(b/TIER));
function sim(tr){let bal=100,ls=0,wins=0,stake=base(bal),busy=0,maxLS=0,W=0,L=0,wiped=false;const dl={HIGHER:0,LOWER:0};
  for(const s of tr){if(s.from<busy)continue;if(dl[s.dir]>=DIR_LIMIT)continue;if(stake>bal)stake=fc(bal);if(stake<=0){wiped=true;break;}busy=s.from+60;
    if(s.win){W++;bal+=stake*(PAYOUT[s.id]||0.87);wins++;ls=0;dl.HIGHER=0;dl.LOWER=0;stake=base(bal);if(wins>=MAXWINS)wins=0;}
    else{L++;bal-=stake;ls++;dl[s.dir]++;if(ls>maxLS)maxLS=ls;stake=(ls>=MAXLOSS-1)?fc(bal):rc(stake*MULT);if(ls>=MAXLOSS){wiped=true;break;}}}
  return{W,L,wr:(W+L)?W/(W+L)*100:null,maxLS,wiped,bal:rc(bal)};}
const median=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);const m=Math.floor(s.length/2);return s.length%2?s[m]:(s[m-1]+s[m])/2;};
const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:0;
function multiWin(tr,tmin,tmax){const WL=WIN_MIN*60,ST=STEP_MIN*60;let n=0,wipes=0;const wrs=[],fins=[],mls=[],trs=[];
  for(let w=tmin;w+WL<=tmax;w+=ST){const seg=tr.filter(s=>s.from>=w&&s.from<w+WL);const r=sim(seg);n++;if(r.wiped)wipes++;if(r.wr!=null)wrs.push(r.wr);fins.push(r.bal);mls.push(r.maxLS);trs.push(seg.length);}
  return{n,wipeRate:n?wipes/n*100:0,wr:mean(wrs),med:median(fins),maxLS:mean(mls),trades:mean(trs)};}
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
  const minC={};for(const id in ASSETS)minC[id]=new Map();
  for(let k=0;k<BLOCKS;k++){const toK=now-k*36000;for(const id of Object.keys(ASSETS)){const rid='m'+(++rn);rm[rid]='MIN'+id+'_'+k;await send(rid,{active_id:Number(id),size:60,to:toK,count:600,only_closed:true});await new Promise(r=>setTimeout(r,120));}}
  await new Promise(r=>setTimeout(r,6000));
  const arrs={};for(const tag in sink){if(!tag.startsWith('MIN'))continue;const id=tag.slice(3).split('_')[0];for(const c of sink[tag])if(c.to-c.from===60)minC[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}
  for(const id of Object.keys(ASSETS))arrs[id]=[...minC[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
  const sigs=[];for(const id of Object.keys(ASSETS)){const arr=arrs[id];for(let i=60;i<arr.length-1;i++){const d=detect(arr,i,arr[i]);if(d)sigs.push({id,i,T:arr[i].from+60,dir:d,from:arr[i].from});}}
  console.error(`phase1: ${sigs.length} union signals`);
  rn=0;for(let s=0;s<sigs.length;s++){const rid='s'+(++rn);rm[rid]='SEC'+s;await send(rid,{active_id:Number(sigs[s].id),size:1,to:sigs[s].T+120,count:600,only_closed:true});await new Promise(r=>setTimeout(r,105));}
  await new Promise(r=>setTimeout(r,9000));
  const trC2C=[],tr5=[];let tmin=Infinity,tmax=-Infinity;
  for(let s=0;s<sigs.length;s++){
    const raw=sink['SEC'+s];if(!raw)continue;const sc=raw.filter(c=>c.to-c.from===1).map(c=>({from:c.from,o:c.open,h:c.max,l:c.min,c:c.close})).sort((a,b)=>a.from-b.from);if(!sc.length)continue;
    const cbt=new Map();for(const c of sc)cbt.set(c.from+1,c.c);const tos=[...cbt.keys()].sort((a,b)=>a-b);
    const priceAt=t=>{if(cbt.has(t))return cbt.get(t);let lo=0,hi=tos.length-1,bb=-1;while(lo<=hi){const m=(lo+hi)>>1;if(tos[m]<=t){bb=m;lo=m+1;}else hi=m-1;}return bb>=0?cbt.get(tos[bb]):null;};
    const {id,i,T,dir,from}=sigs[s];const arr=arrs[id];const settle=priceAt(T+60);if(settle==null)continue;
    tmin=Math.min(tmin,from);tmax=Math.max(tmax,from);
    // close-to-close (entry = complete candle close)
    const ec=arr[i].c;if(settle!==ec)trC2C.push({from,id:Number(id),dir,win:(dir==='HIGHER')===(settle>ec)});
    // LEAD=5: re-detect at T-5 forming state, fill at T-5
    const D=T-5,Fi=arr[i].from;const seg=sc.filter(c=>c.from>=Fi&&c.from<=D);
    if(seg.length>=3){const f={o:seg[0].o,h:Math.max(...seg.map(x=>x.h)),l:Math.min(...seg.map(x=>x.l)),c:seg[seg.length-1].c};const d5=detect(arr,i,f);if(d5){const e5=priceAt(D);if(e5!=null&&e5!==settle)tr5.push({from,id:Number(id),dir:d5,win:(d5==='HIGHER')===(settle>e5)});}}
  }
  trC2C.sort((a,b)=>a.from-b.from);tr5.sort((a,b)=>a.from-b.from);
  const rawWR=t=>{const W=t.filter(x=>x.win).length;return t.length?(W/t.length*100).toFixed(1)+'%':'n/a';};
  const c2c=multiWin(trC2C,tmin,tmax),l5=multiWin(tr5,tmin,tmax);
  console.log(`union · MA10-only · ${sigs.length} signals over ~${((tmax-tmin)/3600).toFixed(0)}h · L5 martingale · ${c2c.n} sliding 5h windows\n`);
  console.log('config                | trades | raw WR | WIPE-RATE | mean WR | median $end | mean maxLS');
  console.log('----------------------|--------|--------|-----------|---------|-------------|----------');
  console.log(`close-to-close (old)  | ${String(trC2C.length).padStart(6)} | ${rawWR(trC2C).padStart(6)} |   ${(c2c.wipeRate.toFixed(0)+'%').padStart(5)}   | ${c2c.wr.toFixed(1)+'%'} | ${('$'+c2c.med.toFixed(2)).padStart(11)} | ${c2c.maxLS.toFixed(1)}`);
  console.log(`LEAD=5 (CURRENT)      | ${String(tr5.length).padStart(6)} | ${rawWR(tr5).padStart(6)} |   ${(l5.wipeRate.toFixed(0)+'%').padStart(5)}   | ${l5.wr.toFixed(1)+'%'} | ${('$'+l5.med.toFixed(2)).padStart(11)} | ${l5.maxLS.toFixed(1)}`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
