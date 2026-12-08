// RESEARCH: does the ADAPTIVE recovery (seq1 if stretched from MA10, else seq3 if trending, else seq2) actually beat
// ALWAYS-seq2 on wipe rate? And does each branch help or HURT vs just staying seq2 on those same losses?
// Mirrors the bot's exact decision: d=|close-m10|/m10 > MA10_THRESH -> seq1; else er10 > ER_T -> seq3; else seq2.
// Paired same-asset ladders per loss, IS/OOS. Reports point estimates (slivers matter — consistency across splits = signal).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||2);
const MA10_THRESH=Number(process.env.RECOVERY_MA10_THRESH||0.0006), ER_T=Number(process.env.RECOVERY_ER_T||0.41);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const pc=(W,N)=>`${N?(W/N*100).toFixed(2):'0'}%±${ci(W,N).toFixed(2)}`;
function dirFor(seq,r,origDir,opp){ return seq===1?origDir : seq===3?opp : (r%2===0?opp:origDir); }
function recAt(M, fromT, origDir, seq){ const opp=origDir==='HIGHER'?'LOWER':'HIGHER';
  for(let r=0;r<4;r++){ const Te=fromT+120*(r+1), Ts=Te+60; const ce=M.get(Te), cs=M.get(Ts);
    if(ce==null||cs==null) return {incomplete:true}; if(cs===ce) continue;
    if((dirFor(seq,r,origDir,opp)==='HIGHER')===(cs>ce)) return {wiped:false}; }
  return {wiped:true}; }
const mk=()=>({adW:0,adT:0,s2W:0,s2T:0, m1:0,m2:0,m3:0, sS1W:0,sS1T:0,sS2W:0,sS2T:0, tS3W:0,tS3T:0,tS2W:0,tS2T:0});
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
  const acc={IS:mk(),OOS:mk()}; let totalLosses=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A = w<ISWINS?acc.IS:acc.OOS;
    const cmap={}; for(const id of IDS){ cmap[id]=new Map(); for(const [from,v] of win[id]) cmap[id].set(from, v.c); }
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      for(let i=60;i<arr.length-12;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;   // losses only
        if(i<11)continue; totalLosses++; const fromT=arr[i].from;
        const d=Math.abs(c-m10[i])/m10[i];                                              // MA10 stretch
        let net=Math.abs(cl[i]-cl[i-10]),path=0; for(let k=i-9;k<=i;k++)path+=Math.abs(cl[k]-cl[k-1]); const er=path>0?net/path:0;  // ER10
        const mode = d>MA10_THRESH ? 1 : (er>ER_T ? 3 : 2);                             // exact bot adaptive decision
        const rAd=recAt(cmap[id],fromT,dir,mode), r2=recAt(cmap[id],fromT,dir,2);
        if(!rAd.incomplete){ A.adT++; if(rAd.wiped)A.adW++; if(mode===1)A.m1++; else if(mode===3)A.m3++; else A.m2++; }
        if(!r2.incomplete){ A.s2T++; if(r2.wiped)A.s2W++; }
        // paired branch diagnostics: on the SAME losses, what adaptive did vs what seq2 would have done
        if(mode===1 && !rAd.incomplete && !r2.incomplete){ A.sS1T++; if(rAd.wiped)A.sS1W++; A.sS2T++; if(r2.wiped)A.sS2W++; }
        if(mode===3 && !rAd.incomplete && !r2.incomplete){ A.tS3T++; if(rAd.wiped)A.tS3W++; A.tS2T++; if(r2.wiped)A.tS2W++; }
      }
    }
  }
  console.log(`\n=== ADAPTIVE vs ALWAYS-SEQ2 · ${totalLosses} 10x20 losses · same-asset L5 ladder · thresh d>${MA10_THRESH} er>${ER_T} ===`);
  for(const [lab,A] of [['IS (0,7d)',acc.IS],['OOS (14-28d)',acc.OOS]]){
    const mTot=A.m1+A.m2+A.m3;
    console.log(`\n${lab}  · mode mix: seq1 ${(A.m1/mTot*100).toFixed(0)}% / seq2 ${(A.m2/mTot*100).toFixed(0)}% / seq3 ${(A.m3/mTot*100).toFixed(0)}%`);
    console.log(`  OVERALL WIPE   adaptive ${pc(A.adW,A.adT)}  vs  always-seq2 ${pc(A.s2W,A.s2T)}   (n=${A.adT})`);
    console.log(`  branch[stretched->seq1]  seq1 ${pc(A.sS1W,A.sS1T)}  vs  seq2-here ${pc(A.sS2W,A.sS2T)}   (n=${A.sS1T})  ${A.sS1T? (A.sS1W/A.sS1T < A.sS2W/A.sS2T ? 'seq1 helps':'seq2 better — branch HURTS'):''}`);
    console.log(`  branch[trending ->seq3]  seq3 ${pc(A.tS3W,A.tS3T)}  vs  seq2-here ${pc(A.tS2W,A.tS2T)}   (n=${A.tS3T})  ${A.tS3T? (A.tS3W/A.tS3T < A.tS2W/A.tS2T ? 'seq3 helps':'seq2 better — branch HURTS'):''}`);
  }
  console.log(`\nRead point estimates + consistency across IS/OOS (not just CI overlap). If both branches HURT in both halves, always-seq2 wins.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
