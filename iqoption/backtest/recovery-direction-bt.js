// RESEARCH: is there a better way to pick the RECOVERY DIRECTION than a static sequence? Static seqs (seq1/2/3) fix the
// pattern at the loss. Dynamic rules instead decide EACH ladder step from information available at that step's entry:
//   follow  — bet the direction of the (about-to-close) entry candle (momentum)
//   fade    — bet against it (mean-reversion)
//   ma10    — price above MA10 -> LOWER (revert to mean), below -> HIGHER
//   ma10tr  — price above MA10 -> HIGHER (trend), below -> LOWER
//   losdir  — bet the direction the market ACTUALLY moved on the losing trade (it beat us once; follow it) = same as seq3 step1 but re-anchored each step to the last losing step's actual move
// Same-asset L5 ladder per 10x20 loss (matches the bot's same-asset recovery), every-other-candle cadence.
// Reports 1-step recovery WR + full-ladder wipe, IS/OOS, n. Slight consistent edges matter — report point estimates.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49,56,63,70,77').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||6);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
// decide a step's direction. ctx: {cl,op,m10}, ei=entry index, origDir=original LOST entry dir, lastMove='UP'/'DOWN' actual move that beat the previous step, r=step#
const RULES = {
  seq1:  (c,ei,o,lm,r)=>o,
  seq2:  (c,ei,o,lm,r)=>r%2===0?(o==='HIGHER'?'LOWER':'HIGHER'):o,
  seq3:  (c,ei,o,lm,r)=>o==='HIGHER'?'LOWER':'HIGHER',
  follow:(c,ei,o,lm,r)=>{const d=c.cl[ei]-c.op[ei]; return d>0?'HIGHER':d<0?'LOWER':null;},
  fade:  (c,ei,o,lm,r)=>{const d=c.cl[ei]-c.op[ei]; return d>0?'LOWER':d<0?'HIGHER':null;},
  ma10:  (c,ei,o,lm,r)=>{if(c.m10[ei]==null)return null; return c.cl[ei]>c.m10[ei]?'LOWER':c.cl[ei]<c.m10[ei]?'HIGHER':null;},
  ma10tr:(c,ei,o,lm,r)=>{if(c.m10[ei]==null)return null; return c.cl[ei]>c.m10[ei]?'HIGHER':c.cl[ei]<c.m10[ei]?'LOWER':null;},
  losdir:(c,ei,o,lm,r)=>lm==='UP'?'HIGHER':'LOWER',   // follow the move that beat the last step
};
function runLadder(rule, ctx, i, origDir) {
  // entry lost at settle i+1; actual losing move:
  let lastMove = ctx.cl[i+1]>ctx.cl[i] ? 'UP':'DOWN';
  let oneStep=null;
  for (let r=0;r<4;r++){ const ei=i+2*(r+1), si=ei+1; if(si>=ctx.cl.length) return {incomplete:true};
    const dir = RULES[rule](ctx,ei,origDir,lastMove,r);
    if (dir==null) { // doji/undecidable -> treat as deferred step: use next candle pair... simplest fair handling: skip ladder (rare)
      return {incomplete:true}; }
    if (ctx.cl[si]===ctx.cl[ei]) continue;             // tie: option refunds, step repeats (consistent with prior harnesses)
    const up=ctx.cl[si]>ctx.cl[ei];
    const win=(dir==='HIGHER')===up;
    if (r===0 && oneStep==null) oneStep=win;
    if (win) return {wiped:false, oneStep};
    lastMove = up?'UP':'DOWN';
  }
  return {wiped:true, oneStep};
}
const mk=()=>{const o={};for(const k in RULES)o[k]={w1:0,n1:0,wipe:0,tot:0};return o;};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='d'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const acc={IS:mk(),OOS:mk()}; let totalLosses=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),op=arr.map(c=>c.o),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      const ctx={cl,op,m10};
      for(let i=60;i<arr.length-12;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;   // losses only
        totalLosses++;
        for(const rule in RULES){ const r=runLadder(rule,ctx,i,dir); if(r.incomplete)continue;
          const a=A[rule]; a.tot++; if(r.wiped)a.wipe++; if(r.oneStep!=null){a.n1++; if(r.oneStep)a.w1++;} }
      }
    }
  }
  const fmt=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)}`;
  console.log(`\n=== RECOVERY DIRECTION RULES · ${totalLosses} 10x20 losses · same-asset L5 ladder · breakeven ~52% ===`);
  for(const [lab,A] of [['IS (first '+ISWINS+' windows)',acc.IS],['OOS (rest)',acc.OOS]]){
    console.log(`\n${lab}`);
    console.log(`  rule    | 1-step recov WR        | ladder wipe            | n`);
    console.log(`  --------|------------------------|------------------------|------`);
    for(const rule in RULES){ const a=A[rule];
      console.log(`  ${rule.padEnd(7)} | ${fmt(a.w1,a.n1).padEnd(22)} | ${fmt(a.wipe,a.tot).padEnd(22)} | ${a.tot}`); }
  }
  console.log(`\nRead consistency across IS/OOS (same winner both halves = signal). Static seq1/2/3 are the baselines.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
