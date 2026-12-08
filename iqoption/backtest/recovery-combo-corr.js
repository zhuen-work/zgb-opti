// Does the candle COMBO at a 10x20 loss predict whether SEQ1 (reversal) or SEQ2 (continuation) recovers?
// Seq1 r1 = same dir as loss (D) -> wins if the recovery candle moves in D (market REVERSES back).
// Seq2 r1 = opposite (¬D)        -> wins if it CONTINUES against D.  They're complementary on the 1st recovery trade.
// So per combo we report Seq1-r1 win% (= reversal rate at the recovery candle). >53.5% favors Seq1, <46.5% favors Seq2.
// Two windows; a usable correlation must hold the SAME way in both.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7), PB_SEP=0.0003;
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='rc'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,160));}}await new Promise(r=>setTimeout(r,6000));return c;}
  console.log('fetching W1...');const W1=await grab(0);
  console.log(`fetching W2 (${OOS_OFFSET}d)...`);const W2=await grab(OOS_OFFSET);
  // collect 10x20 losses with combo + recovery-candle reversal flag
  function losses(win){ const out=[];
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
        // only LOSSES
        if(cl[i+1]===cl[i])continue; const sigWon=(dir==='HIGHER')===(cl[i+1]>cl[i]); if(sigWon)continue;
        // recovery candle = i+2 -> i+3; Seq1 r1 (dir D) wins iff move is in D (reversal back)
        if(cl[i+3]===cl[i+2])continue; const seq1win=(dir==='HIGHER')===(cl[i+3]>cl[i+2]);
        out.push({combo:`${pp}-${pv}-${sig}`, dir, seq1win});
      }
    } return out;
  }
  const L1=losses(W1), L2=losses(W2);
  const combos=[...new Set([...L1,...L2].map(x=>x.combo))].sort();
  console.log(`\n=== COMBO at 10x20 LOSS  →  SEQ1-recovery (reversal) win-rate · W1 / W2 · breakeven 53.5% ===`);
  console.log(`(>53.5% both = combo favors SEQ1 · <46.5% both = favors SEQ2 · ~50% = no correlation, coin flip)\n`);
  console.log('combo (pp-prev-sig) | W1 Seq1-r1 win (n)  | W2 Seq1-r1 win (n)  | verdict');
  console.log('--------------------|---------------------|---------------------|--------');
  const tally=(L,cb)=>{let W=0,Ls=0;for(const x of L){if(x.combo!==cb)continue;if(x.seq1win)W++;else Ls++;}return wr(W,Ls);};
  for(const cb of combos){ const a=tally(L1,cb), b=tally(L2,cb);
    const favS1 = a.pct-a.ci>53.5 && b.pct-b.ci>53.5;
    const favS2 = a.pct+a.ci<46.5 && b.pct+b.ci<46.5;
    const v = favS1?'→ SEQ1 ✅':favS2?'→ SEQ2 ✅':'~coin flip';
    console.log(`${cb.padEnd(19)} | ${(a.pct.toFixed(1)+'% ('+a.N+')').padEnd(19)} | ${(b.pct.toFixed(1)+'% ('+b.N+')').padEnd(19)} | ${v}`);
  }
  const allA=wr(L1.filter(x=>x.seq1win).length, L1.filter(x=>!x.seq1win).length), allB=wr(L2.filter(x=>x.seq1win).length, L2.filter(x=>!x.seq1win).length);
  console.log(`${'ALL losses'.padEnd(19)} | ${(allA.pct.toFixed(1)+'% ('+allA.N+')').padEnd(19)} | ${(allB.pct.toFixed(1)+'% ('+allB.N+')').padEnd(19)} |`);
  console.log(`\n(Seq1-r1 win% = reversal rate at the recovery candle. If no combo is consistently far from 50%, the combo`);
  console.log(` carries no information about reversal-vs-continuation → Seq1 vs Seq2 is a coin flip regardless of pattern.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
