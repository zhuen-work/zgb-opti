// Validate the 9 OTC assets (per user 2026-06-12) for the 10x20 + adaptive-recovery live run.
// Reports: per-asset raw WR (spot a broker-OTC quirk) + aggregate WR (IS/OOS), L5 wipe-rate/median, and the
// MA10-distance p80 + ER median/%>0.41 (sanity-check the adaptive thresholds 0.0006 / 0.41 still fit).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const NEW = {1973:1,2045:1,1941:1,2186:1,2188:1};  // the 5 unvalidated new ones
const IDS=Object.keys(ASSETS); const PAY=0.88; const BLOCKS=Number(process.env.BLOCKS||18), OOS_OFFSET=Number(process.env.OOS_OFFSET||7), PB_SEP=0.0003;
const UNIT=0.064,TIER=2.5,MULT=2.15,MAXLOSS=5,SETTLE=120;
const rc=x=>Math.round(x*100)/100, fc=x=>Math.floor(x*100)/100, baseStake=b=>rc(UNIT*Math.floor(b/TIER));
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ER=(cl,i,N=10)=>{if(i<N)return 0;const net=Math.abs(cl[i]-cl[i-N]);let p=0;for(let k=i-N+1;k<=i;k++)p+=Math.abs(cl[k]-cl[k-1]);return p>0?net/p:0;};
function sigs(arr){ const out=[]; if(arr.length<70)return out; const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
  const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
  const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
  for(let i=60;i<arr.length-1;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
    const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
    let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
    if(!dir)continue; const s=col[i],p=col[i-1],pp=col[i-2];
    const sok=dir==='HIGHER'?s==='R':s==='G', pok=dir==='HIGHER'?p==='G':p==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
    if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
    out.push({from:arr[i].from,dir,entryC:c,nextC:cl[i+1],dist:m10[i]?Math.abs(c-m10[i])/m10[i]:0,er:ER(cl,i)});
  } return out;
}
function simL5(S,startBal){let bal=startBal,ls=0,wins=0,stake=baseStake(startBal),busy=0,wiped=false;
  for(const s of S){if(s.from<busy)continue;if(stake>bal)stake=fc(bal);if(stake<=0){wiped=true;break;}busy=s.from+SETTLE;if(s.nextC===s.entryC)continue;
    const win=(s.dir==='HIGHER')===(s.nextC>s.entryC);
    if(win){bal=rc(bal+stake*PAY);ls=0;stake=baseStake(bal);if(++wins>=5)wins=0;}else{bal=rc(bal-stake);if(++ls>=MAXLOSS){wiped=true;break;}stake=(ls>=MAXLOSS-1)?fc(bal):rc(stake*MULT);}}
  return{wiped,bal};}
const wr=(W,L)=>{const N=W+L;return{N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0};};
const median=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);const m=Math.floor(s.length/2);return s.length%2?s[m]:(s[m-1]+s[m])/2;};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='o'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,6000));return c;}
  console.log('fetching IS...');const W1=await grab(0);
  console.log(`fetching OOS (${OOS_OFFSET}d)...`);const W2=await grab(OOS_OFFSET);
  const S1={},S2={}; for(const id of IDS){ S1[id]=sigs([...W1[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}))); S2[id]=sigs([...W2[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}))); }
  const raww=S=>{let W=0,L=0;for(const s of S){if(s.nextC===s.entryC)continue;if((s.dir==='HIGHER')===(s.nextC>s.entryC))W++;else L++;}return wr(W,L);};
  console.log(`\n=== OTC ASSET VALIDATION · 10x20 raw WR · IS / OOS · breakeven 53.5% ===\n`);
  console.log('asset      | new? | IS WR (n)        | OOS WR (n)       | flag');
  console.log('-----------|------|------------------|------------------|-----');
  for(const id of IDS){ const a=raww(S1[id]),b=raww(S2[id]); const f=(a.N<30||b.N<30)?'thin':((Math.abs(a.pct-50)>8&&Math.abs(b.pct-50)>8&&Math.sign(a.pct-50)===Math.sign(b.pct-50))?'⚠ CHECK':'');
    console.log(`${ASSETS[id].padEnd(10)} | ${(NEW[id]?'NEW':'kept').padEnd(4)} | ${(a.N?a.pct.toFixed(1)+'% ('+a.N+')':'n/a').padEnd(16)} | ${(b.N?b.pct.toFixed(1)+'% ('+b.N+')':'n/a').padEnd(16)} | ${f}`); }
  const allS1=[].concat(...IDS.map(id=>S1[id])), allS2=[].concat(...IDS.map(id=>S2[id]));
  const ag1=raww(allS1), ag2=raww(allS2);
  console.log(`${'AGGREGATE'.padEnd(10)} | all  | ${(ag1.pct.toFixed(1)+'% ('+ag1.N+')').padEnd(16)} | ${(ag2.pct.toFixed(1)+'% ('+ag2.N+')').padEnd(16)} |`);
  // L5 wipe (sliding 5h windows per asset, fresh $100)
  let n=0,wipes=0; const fins=[]; const WL=300*60,ST=60*60;
  for(const id of IDS){ const arr=[...W1[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[0]); if(!arr.length)continue; const amin=arr[0],amax=arr[arr.length-1];
    for(let w=amin;w+WL<=amax;w+=ST){ const seg=S1[id].filter(s=>s.from>=w&&s.from<w+WL); if(seg.length<2)continue; const r=simL5(seg,100); n++; if(r.wiped)wipes++; fins.push(r.bal); } }
  console.log(`\nL5 sim (IS, sliding 5h, fresh $100): wipe-rate ${(wipes/n*100).toFixed(0)}% · median $end $${median(fins).toFixed(2)} · ${n} windows`);
  // threshold sanity
  const dists=allS1.map(s=>s.dist).sort((a,b)=>a-b), ers=allS1.map(s=>s.er).sort((a,b)=>a-b);
  const q=(arr,p)=>arr[Math.floor(p*arr.length)]||0;
  console.log(`\nadaptive threshold sanity (IS signals):`);
  console.log(`  MA10 dist p80 = ${(q(dists,.8)*100).toFixed(4)}%  (current thresh 0.0600%)`);
  console.log(`  ER median = ${q(ers,.5).toFixed(2)}  ·  %ER>0.41 = ${(ers.filter(x=>x>0.41).length/ers.length*100).toFixed(0)}%  (current thresh 0.41)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
