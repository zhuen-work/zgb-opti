// EDGE MINING: the ONLY lever that improves a negative-EV system is the entry win rate. Recovery/depth just reshape
// variance. So slice the 10x20 entry signals by every candle-computable conditioner and look for a sub-population whose
// win rate clears the 53.19% breakeven (0.88 payout) — and holds in BOTH IS and OOS (real edge, not a data-mined fluke).
// Conditioners (all known AT signal time): stack separation, stretch from MA10, MACD-hist magnitude, MA60 slope,
// recent volatility (ATR%), signal-candle body size, hour-of-day. Terciles per numeric feature + per-hour + per-asset.
// FLAG a bucket only if its lower 95% CI bound > breakeven in BOTH halves (the bar for a tradeable edge).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||1);
const PAYOUT=Number(process.env.PAYOUT||0.88); const BE=1/(1+PAYOUT)*100;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const terc=(arr,key)=>{const v=arr.map(x=>x[key]).sort((a,b)=>a-b);return [v[Math.floor(v.length/3)], v[Math.floor(2*v.length/3)]];};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='e'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const IS=[], OOS=[];
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const dst=w<ISWINS?IS:OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),op=arr.map(c=>c.o),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      for(let i=60;i<arr.length-2;i++){ if(m9[i]==null||m60[i]==null||m60[i-10]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue; const win01=((dir==='HIGHER')===(cl[i+1]>cl[i]))?1:0;
        let atr=0; for(let k=i-13;k<=i;k++) atr+=Math.abs(cl[k]-cl[k-1]); atr/=14;
        dst.push({ win:win01, asset:id, hour:new Date(arr[i].from*1000).getUTCHours(),
          sep:Math.abs(m10[i]-m20[i])/m20[i], stretch:Math.abs(c-m10[i])/m10[i], macd:Math.abs(hist[i]||0),
          slope:Math.abs(m60[i]-m60[i-10])/m60[i], vol:atr/c, body:Math.abs(c-op[i])/c });
      }
    }
  }
  const wrOf=L=>{const W=L.reduce((s,x)=>s+x.win,0),N=L.length;return {W,N,pct:N?W/N*100:0,ci:ci(W,N)};};
  console.log(`\n=== 10x20 EDGE MINING · IS ${IS.length} / OOS ${OOS.length} signals · breakeven ${BE.toFixed(2)}% ===`);
  console.log(`overall: IS ${wrOf(IS).pct.toFixed(1)}%±${wrOf(IS).ci.toFixed(1)}  OOS ${wrOf(OOS).pct.toFixed(1)}%±${wrOf(OOS).ci.toFixed(1)}\n`);
  const feats=[['sep','stack separation'],['stretch','dist from MA10'],['macd','MACD-hist mag'],['slope','MA60 slope'],['vol','volatility ATR%'],['body','signal body size']];
  let foundEdge=false;
  for(const [k,label] of feats){ const [t1,t2]=terc([...IS,...OOS],k);
    const bins=[['LOW',x=>x[k]<=t1],['MID',x=>x[k]>t1&&x[k]<=t2],['HIGH',x=>x[k]>t2]];
    console.log(`${label} (tercile):  ${bins.map(([lab,f])=>{const a=wrOf(IS.filter(f)),b2=wrOf(OOS.filter(f));const clears=(a.pct-a.ci>BE)&&(b2.pct-b2.ci>BE);if(clears)foundEdge=true;return `${lab} IS ${a.pct.toFixed(1)}/OOS ${b2.pct.toFixed(1)}${clears?' ★EDGE':''}`;}).join('  |  ')}`);
  }
  console.log(`\nby hour (UTC, IS/OOS WR, only bins with N>=25 both):`);
  for(let hAvg,hr=0;hr<24;hr++){ const a=wrOf(IS.filter(x=>x.hour===hr)),b2=wrOf(OOS.filter(x=>x.hour===hr)); if(a.N<25||b2.N<25)continue;
    const clears=(a.pct-a.ci>BE)&&(b2.pct-b2.ci>BE); if(clears)foundEdge=true;
    console.log(`  ${String(hr).padStart(2)}h: IS ${a.pct.toFixed(1)}%(${a.N}) / OOS ${b2.pct.toFixed(1)}%(${b2.N})${clears?' ★EDGE':''}`); }
  console.log(`\nby asset (IS/OOS WR):`);
  for(const id of IDS){ const a=wrOf(IS.filter(x=>x.asset==id)),b2=wrOf(OOS.filter(x=>x.asset==id)); if(a.N<25&&b2.N<25)continue;
    const clears=(a.pct-a.ci>BE)&&(b2.pct-b2.ci>BE); if(clears)foundEdge=true;
    console.log(`  ${ASSETS[id].padEnd(9)}: IS ${a.pct.toFixed(1)}%(${a.N}) / OOS ${b2.pct.toFixed(1)}%(${b2.N})${clears?' ★EDGE':''}`); }
  console.log(`\n${foundEdge?'★ found a sub-population clearing breakeven in BOTH halves — candidate edge above.':'No bucket clears breakeven (lower-CI > '+BE.toFixed(1)+'%) in both halves — no conditional edge found in these features.'}`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
