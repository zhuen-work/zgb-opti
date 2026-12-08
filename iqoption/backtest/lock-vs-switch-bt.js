// RESEARCH: does recovering on the LOCKED (losing) asset differ from SWITCHING assets during the ladder?
// Modes per 10x20 loss (L5 ladder, every-other-candle):
//   lock    — every step on the losing asset (bot's current same-asset recovery)
//   rotate  — each step on a DIFFERENT asset (deterministic cycle through the others) = what re-targeting did 2026-06-12
//   crossfx — whole ladder on one fixed OTHER asset (every other asset sampled -> n×8)
// Each mode run under seq1/seq2/seq3. Key question: seq2's alternation edge — does it live in within-asset serial
// correlation (lock keeps it, rotate breaks it) or is it structure-only (all modes equal)?
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49,56,63,70,77').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||6);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const stepDir=(seq,r,orig)=>{const opp=orig==='HIGHER'?'LOWER':'HIGHER'; return seq===1?orig : seq===3?opp : (r%2===0?opp:orig);};
// assetForStep: fn(r) -> close-Map for that step's asset (null = no data, ladder incomplete)
// CENSORING FIX: require data for ALL 4 steps up-front. Otherwise a wipe (needs 4 steps) is dropped on missing data
// while an early win (needs 1 step) is kept — biasing wipe DOWN, and harder in rotate (4 different assets) than lock.
function ladder(assetForStep, fromT, origDir, seq){
  for(let r=0;r<4;r++){ const M=assetForStep(r); if(!M) return {incomplete:true};
    const Te=fromT+120*(r+1), Ts=Te+60;
    if(M.get(Te)==null||M.get(Ts)==null) return {incomplete:true}; }
  for(let r=0;r<4;r++){ const M=assetForStep(r);
    const Te=fromT+120*(r+1), Ts=Te+60; const ce=M.get(Te), cs=M.get(Ts);
    if(cs===ce) continue;
    if((stepDir(seq,r,origDir)==='HIGHER')===(cs>ce)) return {wiped:false}; }
  return {wiped:true};
}
const mk=()=>{const o={};for(const m of ['lock','rotate','crossfx'])for(const s of [1,2,3])o[m+s]={w:0,n:0};return o;};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='l'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const acc={IS:mk(),OOS:mk()}; let totalLosses=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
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
        totalLosses++; const fromT=arr[i].from;
        const others=IDS.filter(x=>x!==id);
        const myIdx=IDS.indexOf(id);
        for(const seq of [1,2,3]){
          const rL=ladder(()=>cmap[id],fromT,dir,seq);                                          // lock
          if(!rL.incomplete){ const a=A['lock'+seq]; a.n++; if(rL.wiped)a.w++; }
          const rR=ladder(r=>cmap[others[(myIdx+r)%others.length]],fromT,dir,seq);              // rotate: different asset each step
          if(!rR.incomplete){ const a=A['rotate'+seq]; a.n++; if(rR.wiped)a.w++; }
          for(const jd of others){ const rC=ladder(()=>cmap[jd],fromT,dir,seq);                 // crossfx: one fixed other asset
            if(!rC.incomplete){ const a=A['crossfx'+seq]; a.n++; if(rC.wiped)a.w++; } }
        }
      }
    }
  }
  const fmt=(a)=>`${a.n?(a.w/a.n*100).toFixed(2):'--'}%±${ci(a.w,a.n).toFixed(2)} (n=${a.n})`;
  console.log(`\n=== LOCK vs SWITCH recovery asset · ${totalLosses} 10x20 losses · L5 ladder wipe ===`);
  for(const [lab,A] of [['IS (first '+ISWINS+' windows)',acc.IS],['OOS (rest)',acc.OOS]]){
    console.log(`\n${lab}`);
    console.log(`  seq  | lock (same asset)        | rotate (new asset each step) | crossfx (one other asset)`);
    for(const s of [1,2,3]) console.log(`  seq${s} | ${fmt(A['lock'+s]).padEnd(24)} | ${fmt(A['rotate'+s]).padEnd(28)} | ${fmt(A['crossfx'+s])}`);
  }
  console.log(`\nIf rotate ≈ lock for seq2, alternation's edge is structural (asset-independent). If lock < rotate consistently,`);
  console.log(`the edge lives in within-asset serial correlation and switching assets mid-ladder gives it away.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
