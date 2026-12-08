// Does pausing mid-loss-streak lower the wipe-rate? Tests loss autocorrelation + martingale sim with pause-after-N-losses.
// Union combo, MA10-only. Measures P(loss | prior k losses) and runs L5 multi-window sim with several pause rules.
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP', 1857:'XAUUSD', 2048:'AUS200', 2434:'USD/VND', 2435:'USD/NGN', 2431:'USD/SAR' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const SEP=0.0003;
const BLOCKS=Number(process.env.BLOCKS||16);
const WIN_MIN=Number(process.env.WIN_MIN||300), STEP_MIN=Number(process.env.STEP_MIN||60);
const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHist=(cl)=>{if(cl.length<35)return null;const e12=ema(cl,12),e26=ema(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=ema(ml,9);const i=cl.length-1;return ml[i]-sg[i];};
const psar=(H,L,AFs=0.02,AFt=0.02,AFm=0.20)=>{const n=H.length;if(n<2)return[];const s=new Array(n);let ep,af,t;s[0]=L[0];ep=H[0];af=AFs;t='UP';for(let i=1;i<n;i++){let ns=s[i-1]+af*(ep-s[i-1]);if(t==='UP'){ns=Math.min(ns,L[i-1],i>=2?L[i-2]:L[i-1]);if(L[i]<ns){t='DOWN';s[i]=ep;ep=L[i];af=AFs;}else{s[i]=ns;if(H[i]>ep){ep=H[i];af=Math.min(af+AFt,AFm);}}}else{ns=Math.max(ns,H[i-1],i>=2?H[i-2]:H[i-1]);if(H[i]>ns){t='UP';s[i]=ep;ep=H[i];af=AFs;}else{s[i]=ns;if(L[i]<ep){ep=L[i];af=Math.min(af+AFt,AFm);}}}}return s;};
const colOf=k=>k.c>k.o?'G':(k.c<k.o?'R':'-');
function unionGate(dir,sig,prev,pp){const up=dir==='HIGHER';const live=up?(pp==='R'&&prev==='G'&&sig==='R'):(pp==='G'&&prev==='R'&&sig==='G');const tr=up?(pp==='G'&&prev==='G'&&sig==='R'):(pp==='R'&&prev==='R'&&sig==='G');return live||tr;}
function detect(arr,i){
  const ci=arr.slice(0,i+1).map(c=>c.c);const m10=sma(ci,10),m20=sma(ci,20);if(m10==null||m20==null)return null;
  const c=arr[i].c,hi=arr[i].h,lo=arr[i].l;const stackD=m10<m20&&(m20-m10)/m20>SEP,stackU=m10>m20&&(m10-m20)/m20>SEP;let dir=null;
  if(stackD){if(c<m10&&hi>=m10)dir='LOWER';}else if(stackU){if(c>m10&&lo<=m10)dir='HIGHER';}
  if(!dir)return null;
  const H=arr.slice(0,i).map(x=>x.h),L=arr.slice(0,i).map(x=>x.l);if(H.length>=30){const s=psar(H,L);const sl=s[s.length-1];if(!(dir==='HIGHER'?c>sl:c<sl))return null;}
  const h=macdHist(ci);if(h!=null&&!(dir==='HIGHER'?h>0:h<0))return null;
  if(!unionGate(dir,colOf(arr[i]),colOf(arr[i-1]),colOf(arr[i-2])))return null;return dir;
}
const UNIT=0.064,TIER=2.5,MULT=2.15,MAXLOSS=5,MAXWINS=5,DIR_LIMIT=3;
const rc=x=>Math.round(x*100)/100,fc=x=>Math.floor(x*100)/100;const base=b=>rc(UNIT*Math.floor(b/TIER));
// opt: {mode:'none'|'once'|'spaceout', trigger, pauseSec}
function sim(tr,opt){let bal=100,ls=0,wins=0,stake=base(bal),busy=0,maxLS=0,W=0,L=0,wiped=false,pausedUntil=0,pausedStreak=false;const dl={HIGHER:0,LOWER:0};
  for(const s of tr){if(s.from<busy)continue;if(s.from<pausedUntil)continue;if(dl[s.dir]>=DIR_LIMIT)continue;if(stake>bal)stake=fc(bal);if(stake<=0){wiped=true;break;}busy=s.from+60;
    if(s.win){W++;bal+=stake*(PAYOUT[s.id]||0.87);wins++;ls=0;dl.HIGHER=0;dl.LOWER=0;stake=base(bal);pausedStreak=false;if(wins>=MAXWINS)wins=0;}
    else{L++;bal-=stake;ls++;dl[s.dir]++;if(ls>maxLS)maxLS=ls;stake=(ls>=MAXLOSS-1)?fc(bal):rc(stake*MULT);if(ls>=MAXLOSS){wiped=true;break;}
      if(opt.mode!=='none'&&ls>=opt.trigger){if(opt.mode==='spaceout'||(opt.mode==='once'&&!pausedStreak)){pausedUntil=s.from+opt.pauseSec;pausedStreak=true;}}}}
  return{maxLS,wiped,bal:rc(bal)};}
const median=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);const m=Math.floor(s.length/2);return s.length%2?s[m]:(s[m-1]+s[m])/2;};
const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:0;
function mw(tr,opt,tmin,tmax){const WL=WIN_MIN*60,ST=STEP_MIN*60;let n=0,wipes=0;const fins=[],mls=[];for(let w=tmin;w+WL<=tmax;w+=ST){const seg=tr.filter(s=>s.from>=w&&s.from<w+WL);const r=sim(seg,opt);n++;if(r.wiped)wipes++;fins.push(r.bal);mls.push(r.maxLS);}return{n,wipeRate:n?wipes/n*100:0,med:median(fins),maxLS:mean(mls)};}
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages());const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page);await client.send('Network.enable');
  const cand={};for(const id in ASSETS)cand[id]=new Map();const rm={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=rm[p.request_id];if(!id||!cand[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const now=Math.floor(Date.now()/1000);let rn=0;
  for(let k=0;k<BLOCKS;k++){const toK=now-k*36000;for(const id of Object.keys(ASSETS)){const rid='m'+(++rn);rm[rid]=Number(id);await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});await new Promise(r=>setTimeout(r,120));}}
  await new Promise(r=>setTimeout(r,6000));
  const tr=[];let tmin=Infinity,tmax=-Infinity;
  for(const id of Object.keys(ASSETS)){const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));for(let i=60;i<arr.length-1;i++){const d=detect(arr,i);if(!d)continue;if(arr[i+1].c===arr[i].c)continue;tmin=Math.min(tmin,arr[i].from);tmax=Math.max(tmax,arr[i].from);tr.push({from:arr[i].from,id:Number(id),dir:d,win:(d==='HIGHER')===(arr[i+1].c>arr[i].c)});}}
  tr.sort((a,b)=>a.from-b.from);
  // autocorrelation on the global sorted stream
  let n=tr.length,nL=0,nLL=0,nLLL=0,L=0,Lafter1=0,den1=0,Lafter2=0,den2=0,Lafter3=0,den3=0;
  for(let i=0;i<tr.length;i++){if(!tr[i].win)L++;}
  for(let i=1;i<tr.length;i++){if(!tr[i-1].win){den1++;if(!tr[i].win)Lafter1++;}}
  for(let i=2;i<tr.length;i++){if(!tr[i-1].win&&!tr[i-2].win){den2++;if(!tr[i].win)Lafter2++;}}
  for(let i=3;i<tr.length;i++){if(!tr[i-1].win&&!tr[i-2].win&&!tr[i-3].win){den3++;if(!tr[i].win)Lafter3++;}}
  console.log(`union · MA10-only · ${n} trades over ~${((tmax-tmin)/3600).toFixed(0)}h\n`);
  console.log('=== LOSS AUTOCORRELATION (does a loss make the next trade more likely to lose?) ===');
  console.log(`P(loss) overall            : ${(L/n*100).toFixed(1)}%`);
  console.log(`P(loss | prev 1 = L)       : ${(Lafter1/den1*100).toFixed(1)}%  (n=${den1})`);
  console.log(`P(loss | prev 2 = LL)      : ${(Lafter2/den2*100).toFixed(1)}%  (n=${den2})`);
  console.log(`P(loss | prev 3 = LLL)     : ${(Lafter3/den3*100).toFixed(1)}%  (n=${den3})`);
  console.log(`  -> if these rise with more prior losses, losses CLUSTER and pausing can help.\n`);
  const variants=[
    ['baseline (no pause)        ',{mode:'none'}],
    ['pause 20m ONCE at ls=2     ',{mode:'once',trigger:2,pauseSec:1200}],
    ['SPACE OUT 20m each ls>=2   ',{mode:'spaceout',trigger:2,pauseSec:1200}],
    ['SPACE OUT 10m each ls>=2   ',{mode:'spaceout',trigger:2,pauseSec:600}],
    ['SPACE OUT 20m each ls>=3   ',{mode:'spaceout',trigger:3,pauseSec:1200}],
    ['SPACE OUT 30m each ls>=2   ',{mode:'spaceout',trigger:2,pauseSec:1800}],
  ];
  console.log('=== MARTINGALE WIPE-RATE by pause rule (L5, sliding 5h windows) ===');
  console.log('rule                        | wipe-rate | median $end | mean maxLS');
  console.log('----------------------------|-----------|-------------|----------');
  for(const [lbl,opt] of variants){const r=mw(tr,opt,tmin,tmax);console.log(`${lbl} |   ${(r.wipeRate.toFixed(0)+'%').padStart(5)}   | ${('$'+r.med.toFixed(2)).padStart(11)} | ${r.maxLS.toFixed(2)}`);}
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
