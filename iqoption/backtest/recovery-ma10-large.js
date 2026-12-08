// LARGER-SAMPLE test of: distance-from-MA10 at a 10x20 loss → reversal rate at the recovery candle (= Seq1-r1 win%).
// Pools 5 non-overlapping windows (offsets 0/7/14/21/28d). Breaks distance |close-m10|/m10 into QUINTILES to see the
// gradient, with tight CIs. OOS check: split windows into two halves, compare the extreme buckets. breakeven 53.5%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28').split(',').map(Number);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const wr=(W,L)=>{const N=W+L;return{N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0};};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='m'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  function losses(win, widx){ const out=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<70) continue;
      const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      for(let i=60;i<arr.length-3;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;  // losses only
        if(cl[i+3]===cl[i+2])continue; const seq1win=(dir==='HIGHER')===(cl[i+3]>cl[i+2]);
        out.push({dist:Math.abs(c-m10[i])/m10[i], seq1win, widx});
      }
    } return out;
  }
  const ALL=[];
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching offset ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); ALL.push(...losses(win,w)); }
  console.log(`\n=== distance-from-MA10 → SEQ1 (reversal) win% · pooled ${ALL.length} losses across ${OFFSETS.length} windows · breakeven 53.5% ===\n`);
  const qWR=(L)=>{ const s=[...L].sort((a,b)=>a.dist-b.dist); const out=[]; for(let q=0;q<5;q++){ const seg=s.slice(Math.floor(q*s.length/5),Math.floor((q+1)*s.length/5)); let W=0,Ls=0; for(const x of seg){if(x.seq1win)W++;else Ls++;} out.push(wr(W,Ls)); } return out; };
  const Q=qWR(ALL);
  console.log('distance quintile     | trades | Seq1-r1 win | 95% CI    | vs 53.5%');
  console.log('----------------------|--------|-------------|-----------|---------');
  ['Q1 nearest MA10','Q2','Q3','Q4','Q5 farthest'].forEach((nm,q)=>{ const r=Q[q];
    console.log(`${nm.padEnd(21)} | ${String(r.N).padStart(6)} | ${(r.pct.toFixed(1)+'%').padStart(11)} | ±${r.ci.toFixed(1)}pts | ${r.pct-r.ci>53.5?'✅ >BE':r.pct+r.ci<46.5?'✅ <BE(Seq2)':'~50'}`); });
  const ds=ALL.map(x=>x.dist).sort((a,b)=>a-b); const pct=p=>ds[Math.floor(p*ds.length)]||0;
  console.log(`\ndist |close-m10|/m10 percentiles: p50=${(pct(0.5)*100).toFixed(4)}%  p70=${(pct(0.7)*100).toFixed(4)}%  p80=${(pct(0.8)*100).toFixed(4)}%  p90=${(pct(0.9)*100).toFixed(4)}%`);
  // OOS: split windows into two halves
  const half=Math.ceil(OFFSETS.length/2);
  const A=ALL.filter(x=>x.widx<half), B=ALL.filter(x=>x.widx>=half);
  const extreme=(L)=>{ const s=[...L].sort((a,b)=>a.dist-b.dist); const f=s.slice(0,Math.floor(s.length/5)), fa=s.slice(Math.floor(4*s.length/5)); const w=g=>{let W=0,Ls=0;for(const x of g){if(x.seq1win)W++;else Ls++;}return wr(W,Ls);}; return {near:w(f), far:w(fa)}; };
  const ea=extreme(A), eb=extreme(B);
  console.log(`\n=== OOS split (windows ${OFFSETS.slice(0,half).join('/')}d vs ${OFFSETS.slice(half).join('/')}d) — extreme buckets ===\n`);
  console.log(`half-A: nearest ${ea.near.pct.toFixed(1)}% (${ea.near.N})  farthest ${ea.far.pct.toFixed(1)}% (${ea.far.N})`);
  console.log(`half-B: nearest ${eb.near.pct.toFixed(1)}% (${eb.near.N})  farthest ${eb.far.pct.toFixed(1)}% (${eb.far.N})`);
  const allW=wr(ALL.filter(x=>x.seq1win).length, ALL.filter(x=>!x.seq1win).length);
  console.log(`\nALL pooled: ${allW.pct.toFixed(1)}% (${allW.N})`);
  console.log(`(monotone rise Q1→Q5 + farthest >53.5% in BOTH halves = real "stretched→reversal/Seq1" edge.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
