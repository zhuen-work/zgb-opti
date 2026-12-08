// 10x20 entry + every-candle martingale recovery after a loss. Compare recovery DIRECTION policies:
//   SEQ1 = keep the SAME direction as the original lost signal every recovery candle (= betting reversal each step)
//   SEQ2 = ALTERNATE direction each recovery candle (HIGHER lost -> LOWER -> HIGHER -> ...) (= betting continuation)
// Initial entry only on a real 10x20 signal at base stake; on a loss, enter EVERY next contiguous candle (martingale
// L5, wipe at 5 losses) until a win, then reset. Per-asset fresh $100 over sliding windows. Two windows (IS/OOS).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7);
const WIN_MIN=Number(process.env.WIN_MIN||300), STEP_MIN=Number(process.env.STEP_MIN||60), PB_SEP=0.0003;
const MART=(process.env.MART_MODE||'L5').toUpperCase();
const UNIT=MART==='L6'?0.029375:0.064, TIER=2.5, MULT=MART==='L6'?2.1525:2.15, MAXLOSS=MART==='L6'?6:5;
const rc=x=>Math.round(x*100)/100, fc=x=>Math.floor(x*100)/100, baseStake=b=>rc(UNIT*Math.floor(b/TIER));
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l,AFs=0.02,AFp=0.02,AFm=0.20){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=AFs;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=AFs;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+AFp,AFm);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=AFs;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+AFp,AFm);}}}sar[i]=s;}return sar;}
function build(arr){ const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
  const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
  const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
  const sig=new Array(arr.length).fill(null);
  for(let i=60;i<arr.length-1;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
    const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
    let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
    if(!dir)continue; const s=col[i],p=col[i-1],pp=col[i-2];
    const sok=dir==='HIGHER'?s==='R':s==='G', pok=dir==='HIGHER'?p==='G':p==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
    if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
    sig[i]=dir;
  }
  return {sig};
}
// simulate one asset slice. seq: 1=same, 2=alternate. returns stats.
function sim(arr, sigArr, id, seq){
  let bal=100, i=60, recW=0,recL=0, wiped=false, recoveries=0, recovered=0;
  const pay=PAYOUT[id]||0.87;
  while(i<arr.length-1){
    if(arr[i+1].from-arr[i].from!==60){ i++; continue; }
    if(sigArr[i]==null){ i++; continue; }
    // initial signal entry
    let dir=sigArr[i], stake=baseStake(bal); if(stake>bal)stake=fc(bal); if(stake<=0){wiped=true;break;}
    const up0=arr[i+1].c>arr[i].c; if(arr[i+1].c===arr[i].c){ i++; continue; }
    let won=(dir==='HIGHER')===up0;
    if(won){ bal+=stake*pay; i++; continue; }   // signal won -> reset, scan on
    bal-=stake; // signal lost -> recovery
    // REST-1 cadence (per user): enter, wait for result, rest 1 candle, enter again => entries every OTHER candle.
    recoveries++; let ls=1; stake=rc(stake*MULT); const origDir=dir; let recIdx=0; let j=i+2;  // skip the settle/rest candle
    let resolved=false;
    while(j<arr.length-1){
      if(arr[j+1].from-arr[j].from!==60){ j+=2; continue; }   // need contiguous outcome candle
      recIdx++;
      const oppDir = origDir==='HIGHER'?'LOWER':'HIGHER';
      const rdir = seq===1 ? origDir : seq===3 ? oppDir : ( (origDir==='HIGHER') === (recIdx%2===0) ? 'HIGHER':'LOWER' );
      // seq2: recIdx=1 -> opposite of orig; recIdx=2 -> orig; alternating each entry
      if(stake>bal)stake=fc(bal); if(stake<=0){ wiped=true; break; }
      if(arr[j+1].c===arr[j].c){ j+=2; continue; }
      const up=arr[j+1].c>arr[j].c; const rwon=(rdir==='HIGHER')===up;
      if(rwon){ recW++; bal+=stake*pay; recovered++; resolved=true; j+=2; break; }
      else { recL++; bal-=stake; ls++; if(ls>=MAXLOSS){ wiped=true; break; } stake=rc(stake*MULT); j+=2; }  // rest 1 candle then re-enter
    }
    if(wiped) break;
    i = resolved ? j : j+1;
  }
  return { endBal:rc(bal), wiped, recW, recL, recoveries, recovered };
}
const wr=(W,L)=>{const N=W+L;return N?W/N*100:0;};
const median=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);const m=Math.floor(s.length/2);return s.length%2?s[m]:(s[m-1]+s[m])/2;};
const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:0;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='rs'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,160));}}await new Promise(r=>setTimeout(r,6000));return c;}
  console.log('fetching window 1...');const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`);const W2=await grab(OOS_OFFSET);
  const WL=WIN_MIN*60,ST=STEP_MIN*60;
  function run(win){ const out={1:{recW:0,recL:0,wipes:0,n:0,fins:[],recov:0,recovs:0},2:{recW:0,recL:0,wipes:0,n:0,fins:[],recov:0,recovs:0},3:{recW:0,recL:0,wipes:0,n:0,fins:[],recov:0,recovs:0}};
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<120)continue;
      const amin=arr[0].from, amax=arr[arr.length-1].from;
      for(let w=amin;w+WL<=amax;w+=ST){ const slice=arr.filter(c=>c.from>=w&&c.from<w+WL+120); if(slice.length<70)continue;
        const {sig}=build(slice);
        for(const seq of [1,2,3]){ const r=sim(slice,sig,id,seq); const o=out[seq]; o.n++; o.recW+=r.recW; o.recL+=r.recL; if(r.wiped)o.wipes++; o.fins.push(r.endBal); o.recov+=r.recovered; o.recovs+=r.recoveries; }
      }
    } return out;
  }
  const A=run(W1), B=run(W2);
  console.log(`\n=== 10x20 + EVERY-CANDLE RECOVERY · SEQ1 (same dir) vs SEQ2 (alternate) · W1 now / W2 ${OOS_OFFSET}d ===`);
  console.log(`(fresh $100, sliding ${WIN_MIN}min/${STEP_MIN}min, per-asset, L5 wipe)\n`);
  console.log('window | seq        | recovery WR (trades) | recover% (of dips) | wipe-rate | median $end');
  console.log('-------|------------|----------------------|--------------------|-----------|------------');
  const row=(wl,name,o)=>console.log(`${wl.padEnd(6)} | ${name.padEnd(10)} | ${(wr(o.recW,o.recL).toFixed(1)+'% ('+(o.recW+o.recL)+')').padEnd(20)} | ${((o.recovs?o.recov/o.recovs*100:0).toFixed(1)+'% ('+o.recovs+')').padEnd(18)} | ${((o.wipes/o.n*100).toFixed(0)+'%').padStart(8)}  | $${median(o.fins).toFixed(2)}`);
  row('W1','SEQ1 same',A[1]); row('W1','SEQ2 alt',A[2]); row('W1','SEQ3 opp',A[3]);
  console.log('-------|------------|----------------------|--------------------|-----------|------------');
  row('W2','SEQ1 same',B[1]); row('W2','SEQ2 alt',B[2]); row('W2','SEQ3 opp',B[3]);
  console.log(`\n(recovery WR = win rate of the every-candle recovery trades · recover% = dips that won back before a 5-loss wipe)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
