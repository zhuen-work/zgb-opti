// Which regime feature best predicts SEQ1 (reversal) vs SEQ2 (continuation) recovery? Compares, per 10x20 loss:
//   d_m10 = |close-m10|/m10 (current adaptive)   d_m20 = |close-m20|/m20   sep = |m10-m20|/m20 (the 10x20 trend strength)
// Reports Seq1-recovery (r1) win% in the NEAR (T1) vs FAR (T3) tercile of each feature, IS (0/7d) vs OOS (14/21d).
// Best feature = biggest CONSISTENT T3>T1 spread with T3 clearing the 53.5% breakeven in both halves.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=[0,7,14,21]; const ISWINS=2;  // first 2 windows = IS, rest = OOS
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='f'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const IS=[], OOS=[];
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const dst=w<ISWINS?IS:OOS;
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
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;
        if(cl[i+3]===cl[i+2])continue; const seq1win=(dir==='HIGHER')===(cl[i+3]>cl[i+2]);
        dst.push({ d_m10:Math.abs(c-m10[i])/m10[i], d_m20:Math.abs(c-m20[i])/m20[i], sep:Math.abs(m10[i]-m20[i])/m20[i], seq1win });
      }
    }
  }
  const FEATS=['d_m10','d_m20','sep'];
  const NAMES={d_m10:'close-vs-MA10 (current)', d_m20:'close-vs-MA20', sep:'m10-m20 sep (10x20 trend)'};
  function terc(L,feat,t){ const s=[...L].sort((a,b)=>a[feat]-b[feat]); const seg = t===1?s.slice(0,Math.floor(s.length/3)) : s.slice(Math.floor(2*s.length/3)); let W=0,Ls=0; for(const x of seg){if(x.seq1win)W++;else Ls++;} return wr(W,Ls); }
  console.log(`\n=== feature → SEQ1-recovery win% · NEAR (T1) vs FAR (T3) tercile · IS ${IS.length} / OOS ${OOS.length} losses · breakeven 53.5% ===\n`);
  console.log('feature                    | T1 near (IS/OOS)      | T3 far (IS/OOS)       | far>near both? clears BE?');
  console.log('---------------------------|-----------------------|-----------------------|---------------------------');
  for(const f of FEATS){ const n1i=terc(IS,f,1),n1o=terc(OOS,f,1),n3i=terc(IS,f,3),n3o=terc(OOS,f,3);
    const consist = n3i.pct>n1i.pct && n3o.pct>n1o.pct;  // far>near in both halves
    const clears = n3i.pct-n3i.ci>53.5 && n3o.pct-n3o.ci>53.5;
    console.log(`${NAMES[f].padEnd(26)} | ${(n1i.pct.toFixed(1)+'% / '+n1o.pct.toFixed(1)+'%').padEnd(21)} | ${(n3i.pct.toFixed(1)+'% / '+n3o.pct.toFixed(1)+'%').padEnd(21)} | ${consist?'YES':'no '}            ${clears?'✅':''}`);
  }
  console.log(`\n(far-tercile = most stretched/strongest-trend. A better feature than MA10 = larger consistent T3>T1 gap.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
