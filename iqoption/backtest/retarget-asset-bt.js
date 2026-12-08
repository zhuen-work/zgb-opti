// RESEARCH: does the re-target ASSET CHOICE change recovery outcomes? When a 10x20 entry LOSES on asset A, the recovery
// either re-enters A (locked) or — if A's feed has gapped — re-targets onto a different asset B, carrying the same
// seq direction. This tests, on historical candles, whether recovering on the SAME asset vs a DIFFERENT asset changes:
//   (1) the 1-step recovery win rate (the core question — each recovery step is one directional bet), and
//   (2) the full L5 ladder wipe rate.
// Timestamp-aligned so a recovery on asset B is evaluated on B's price at the SAME wall-clock minute as A's recovery.
// If same ≈ cross within CI, asset choice is irrelevant and "first tradeable" is justified by data, not a hunch.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28').split(',').map(Number); const ISWINS=2;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const wr=(W,L)=>{const N=W+L;return{N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0};};
// recovery ladder via timestamp lookups on a from->close Map. step r enters at fromT+120*(r+1), settles +60. seq2 alternates.
function recAt(M, fromT, origDir, seq){ const opp=origDir==='HIGHER'?'LOWER':'HIGHER';
  for(let r=0;r<4;r++){ const Te=fromT+120*(r+1), Ts=Te+60; const ce=M.get(Te), cs=M.get(Ts);
    if(ce==null||cs==null) return {incomplete:true}; if(cs===ce) continue; const up=cs>ce;
    const dir = seq===3 ? opp : (r%2===0?opp:origDir);
    if((dir==='HIGHER')===up) return {wiped:false}; }
  return {wiped:true}; }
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='r'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  // accumulators: 1-step recovery wins, and ladder wipes, for SAME-asset vs CROSS-asset, split IS/OOS
  const acc = { IS:{s1W:0,s1L:0,c1W:0,c1L:0, sWipe:0,sTot:0, cWipe:0,cTot:0}, OOS:{s1W:0,s1L:0,c1W:0,c1L:0, sWipe:0,sTot:0, cWipe:0,cTot:0} };
  let totalLosses=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const bucket = w<ISWINS?acc.IS:acc.OOS;
    // per-asset close map (from->close) for cross-asset lookups this window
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
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;   // keep ONLY losses (entry lost)
        totalLosses++;
        const fromT=arr[i].from; const recovDir = dir==='HIGHER'?'LOWER':'HIGHER';  // seq2 first recovery step = opposite of (losing) entry dir
        const Te=fromT+120, Ts=fromT+180;
        // (1) 1-step recovery, SAME asset
        const se=cmap[id].get(Te), ss=cmap[id].get(Ts);
        if(se!=null&&ss!=null&&ss!==se){ const win1=(recovDir==='HIGHER')===(ss>se); if(win1)bucket.s1W++; else bucket.s1L++; }
        // ladder wipe, SAME asset (seq2)
        { const r=recAt(cmap[id],fromT,dir,2); if(!r.incomplete){ bucket.sTot++; if(r.wiped)bucket.sWipe++; } }
        // (1)+(2) CROSS asset: every OTHER asset evaluated at the SAME timestamps
        for(const jd of IDS){ if(jd===id) continue;
          const xe=cmap[jd].get(Te), xs=cmap[jd].get(Ts);
          if(xe!=null&&xs!=null&&xs!==xe){ const win1=(recovDir==='HIGHER')===(xs>xe); if(win1)bucket.c1W++; else bucket.c1L++; }
          const r=recAt(cmap[jd],fromT,dir,2); if(!r.incomplete){ bucket.cTot++; if(r.wiped)bucket.cWipe++; }
        }
      }
    }
  }
  const fmt=(W,L)=>{const r=wr(W,L);return `${r.pct.toFixed(1)}%±${r.ci.toFixed(1)} (n=${r.N})`;};
  const wipe=(w,t)=>`${t?(w/t*100).toFixed(1):'0'}%±${t?(1.96*Math.sqrt((w/t)*(1-w/t)/t)*100).toFixed(1):'0'} (n=${t})`;
  console.log(`\n=== RE-TARGET ASSET RESEARCH · ${totalLosses} 10x20 losses · seq2 recovery · breakeven ~52% (0.88 payout) ===`);
  console.log(`\n1-STEP RECOVERY WIN RATE  (same asset vs any-other asset, same minute, same direction)`);
  console.log(`              | SAME asset            | CROSS asset (re-target)`);
  console.log(`  IS (0,7d)   | ${fmt(acc.IS.s1W,acc.IS.s1L).padEnd(21)} | ${fmt(acc.IS.c1W,acc.IS.c1L)}`);
  console.log(`  OOS(14-28d) | ${fmt(acc.OOS.s1W,acc.OOS.s1L).padEnd(21)} | ${fmt(acc.OOS.c1W,acc.OOS.c1L)}`);
  console.log(`\nFULL L5 LADDER WIPE RATE  (recovery exhausts 5 losses)`);
  console.log(`              | SAME asset            | CROSS asset (re-target)`);
  console.log(`  IS (0,7d)   | ${wipe(acc.IS.sWipe,acc.IS.sTot).padEnd(21)} | ${wipe(acc.IS.cWipe,acc.IS.cTot)}`);
  console.log(`  OOS(14-28d) | ${wipe(acc.OOS.sWipe,acc.OOS.sTot).padEnd(21)} | ${wipe(acc.OOS.cWipe,acc.OOS.cTot)}`);
  console.log(`\nVERDICT: if SAME and CROSS overlap within ±CI in OOS, the re-target asset choice does not change recovery outcomes.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
