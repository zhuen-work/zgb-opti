// Under WHICH condition is SEQ3 (commit-opposite) better than SEQ2 (alternate)? Hypothesis: choppy/low-trend markets
// (Seq3 catches the oscillation), Seq2 in trending. Classify each 10x20 loss by the EFFICIENCY RATIO (ER) of the prior
// 10 candles (net move / path length; ~1 = strong trend, ~0 = chop) — a feature known AT the loss — then compare wipe-rate.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003, ERN=Number(process.env.ERN||10);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28').split(',').map(Number);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
function rec(cl,i,seq,origDir){ const opp=origDir==='HIGHER'?'LOWER':'HIGHER';
  for(let r=0;r<4;r++){ const ei=i+2*(r+1), oi=ei+1; if(oi>=cl.length) return {wiped:false};
    if(cl[oi]===cl[ei]) continue; const up=cl[oi]>cl[ei];
    const dir = seq===3 ? opp : (r%2===0?opp:origDir);
    if((dir==='HIGHER')===up) return {wiped:false}; }
  return {wiped:true};
}
function ER(cl,i,N){ if(i<N) return null; const net=Math.abs(cl[i]-cl[i-N]); let path=0; for(let k=i-N+1;k<=i;k++) path+=Math.abs(cl[k]-cl[k-1]); return path>0?net/path:0; }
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
  const ALL=[];
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]);
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      for(let i=60;i<arr.length-10;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;
        const er=ER(cl,i,ERN); if(er==null)continue;
        ALL.push({er, s2w:rec(cl,i,2,dir).wiped, s3w:rec(cl,i,3,dir).wiped, w:w});
      }
    }
  }
  const stat=(L,key)=>{const n=L.length,wi=L.filter(x=>x[key]).length;return {n,wipe:n?wi/n*100:0,ci:n?1.96*Math.sqrt((wi/n)*(1-wi/n)/n)*100:0};};
  console.log(`\n=== SEQ2 vs SEQ3 wipe-rate by ER (trendiness) tercile · ${ALL.length} losses · ER over ${ERN} candles ===\n`);
  console.log('trendiness            | losses | Seq2 wipe   | Seq3 wipe   | who wins');
  console.log('----------------------|--------|-------------|-------------|--------');
  const ers=ALL.map(x=>x.er).sort((a,b)=>a-b); const c1=ers[Math.floor(ALL.length/3)], c2=ers[Math.floor(2*ALL.length/3)];
  const buckets=[['LOW ER (choppy)',x=>x.er<=c1],['MID ER',x=>x.er>c1&&x.er<=c2],['HIGH ER (trending)',x=>x.er>c2]];
  for(const [lab,f] of buckets){ const L=ALL.filter(f); const a=stat(L,'s2w'), b=stat(L,'s3w');
    console.log(`${lab.padEnd(21)} | ${String(L.length).padStart(6)} | ${(a.wipe.toFixed(1)+'%±'+a.ci.toFixed(1)).padEnd(11)} | ${(b.wipe.toFixed(1)+'%±'+b.ci.toFixed(1)).padEnd(11)} | ${b.wipe<a.wipe-0.5?'SEQ3 ✅':a.wipe<b.wipe-0.5?'Seq2':'≈'}`); }
  console.log(`\nER cuts: low<=${c1.toFixed(2)}  high>${c2.toFixed(2)}  (lower ER = choppier).  Seq3 wins if its wipe-rate is lower in a bucket.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
