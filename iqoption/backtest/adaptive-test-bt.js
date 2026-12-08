// 3-WAY ADAPTIVE recovery vs plain SEQ2 (and seq1/seq3 reference). Per first loss: stretched (|close-m10|/m10 > MA_T)
// → seq1 (revert); else high efficiency-ratio (ER > ER_T, trending) → seq3 (ride); else → seq2 (hedge). Mode locked
// per recovery. Full sliding-window sessions, fresh $100, L5, every-other-candle recovery. Compare wipe-rate + median.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7);
const WIN_MIN=Number(process.env.WIN_MIN||300), STEP_MIN=Number(process.env.STEP_MIN||60), PB_SEP=0.0003;
const MA_T=Number(process.env.MA_T||0.0006), ER_T=Number(process.env.ER_T||0.41), ERN=10;
const UNIT=0.064,TIER=2.5,MULT=2.15,MAXLOSS=5;
const rc=x=>Math.round(x*100)/100, fc=x=>Math.floor(x*100)/100, baseStake=b=>rc(UNIT*Math.floor(b/TIER));
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
function build(arr){ const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
  const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
  const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-')); const sig=new Array(arr.length).fill(null);
  const er=new Array(arr.length).fill(null);
  for(let i=ERN;i<arr.length;i++){ const net=Math.abs(cl[i]-cl[i-ERN]); let p=0; for(let k=i-ERN+1;k<=i;k++)p+=Math.abs(cl[k]-cl[k-1]); er[i]=p>0?net/p:0; }
  for(let i=60;i<arr.length-1;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
    const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
    let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
    if(!dir)continue; const s=col[i],p=col[i-1],pp=col[i-2];
    const sok=dir==='HIGHER'?s==='R':s==='G', pok=dir==='HIGHER'?p==='G':p==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
    if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
    sig[i]=dir;
  }
  return {sig,m10,er,cl};
}
function sim(arr, B, id, mode){ // mode: 'seq1'|'seq2'|'seq3'|'adaptive'
  const {sig,m10,er,cl}=B; const pay=PAYOUT[id]||0.87;
  let bal=100, i=60, wiped=false, recoveries=0, recovered=0;
  while(i<arr.length-1){
    if(arr[i+1].from-arr[i].from!==60){ i++; continue; }
    if(sig[i]==null){ i++; continue; }
    let dir=sig[i], stake=baseStake(bal); if(stake>bal)stake=fc(bal); if(stake<=0){wiped=true;break;}
    if(cl[i+1]===cl[i]){ i++; continue; }
    if((dir==='HIGHER')===(cl[i+1]>cl[i])){ bal=rc(bal+stake*pay); i++; continue; }  // signal win
    bal=rc(bal-stake); recoveries++;
    // decide recovery mode
    let m=mode;
    if(mode==='adaptive'){ const dist=m10[i]?Math.abs(cl[i]-m10[i])/m10[i]:0; m = dist>MA_T?'seq1':((er[i]!=null&&er[i]>ER_T)?'seq3':'seq2'); }
    const origDir=dir, opp=origDir==='HIGHER'?'LOWER':'HIGHER';
    let ls=1, stake2=rc(stake*MULT), j=i+2, recIdx=0, resolved=false;
    while(j<arr.length-1){
      if(arr[j+1].from-arr[j].from!==60){ break; } recIdx++;
      const rdir = m==='seq1'?origDir : m==='seq3'?opp : ((recIdx%2===1)?opp:origDir);  // seq2 alternate (r1=opp)
      if(stake2>bal)stake2=fc(bal); if(stake2<=0){wiped=true;break;}
      if(cl[j+1]===cl[j]){ j+=2; continue; }
      const won=(rdir==='HIGHER')===(cl[j+1]>cl[j]);
      if(won){ bal=rc(bal+stake2*pay); recovered++; resolved=true; j+=2; break; }
      else { bal=rc(bal-stake2); ls++; if(ls>=MAXLOSS){wiped=true;break;} stake2=rc(stake2*MULT); j+=2; }
    }
    if(wiped)break; i= resolved? j : j+1;
  }
  return {endBal:rc(bal), wiped};
}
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='a'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  console.log('fetching W1...');const W1=await grab(0);
  console.log(`fetching W2 (${OOS_OFFSET}d)...`);const W2=await grab(OOS_OFFSET);
  const WL=WIN_MIN*60, ST=STEP_MIN*60; const MODES=['seq2','adaptive','seq1','seq3'];
  function runWin(win){ const agg={}; for(const m of MODES)agg[m]={n:0,wipes:0,fins:[]};
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<120)continue;
      const amin=arr[0].from, amax=arr[arr.length-1].from;
      for(let w=amin;w+WL<=amax;w+=ST){ const slice=arr.filter(c=>c.from>=w&&c.from<w+WL+120); if(slice.length<70)continue; const B=build(slice);
        for(const m of MODES){ const r=sim(slice,B,id,m); const o=agg[m]; o.n++; if(r.wiped)o.wipes++; o.fins.push(r.endBal); } }
    } return agg;
  }
  const A=runWin(W1), Bb=runWin(W2);
  console.log(`\n=== ADAPTIVE vs SEQ2 (+seq1/seq3 ref) · fresh $100 sliding ${WIN_MIN}/${STEP_MIN}min · MA_T ${(MA_T*100).toFixed(3)}% ER_T ${ER_T} ===\n`);
  console.log('mode      | W1 wipe | W1 med $ | W2 wipe | W2 med $');
  console.log('----------|---------|----------|---------|--------');
  for(const m of MODES){ const a=A[m], b=Bb[m];
    console.log(`${m.padEnd(9)} | ${((a.wipes/a.n*100).toFixed(0)+'%').padStart(6)}  | ${('$'+median(a.fins).toFixed(2)).padStart(8)} | ${((b.wipes/b.n*100).toFixed(0)+'%').padStart(6)}  | ${('$'+median(b.fins).toFixed(2)).padStart(8)}`); }
  console.log(`\n(adaptive beats seq2 only if its wipe is lower AND/OR median higher in BOTH windows)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
