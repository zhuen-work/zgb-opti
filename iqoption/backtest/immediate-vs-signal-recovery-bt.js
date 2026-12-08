// RESEARCH: after a 10x20 loss, is it better to (A) IMMEDIATELY run the seq2 recovery ladder (re-enter every other
// candle on the same asset, no signal needed — current bot) or (B) WAIT for the next valid 10x20 SETUP and put the
// martingale stake on that signal (signal-based recovery), chaining until a win or 4 recovery losses (L5 wipe)?
//   B-any  — next signal on ANY asset
//   B-same — next signal on the SAME asset only
// FAIRNESS: censoring is asymmetric (a wipe needs 4 legs, an early win 1), so a ladder only counts if it RESOLVED
// (win or wipe) inside the window — and the head-to-head table is restricted to losses where ALL THREE modes resolved.
// Also reports median time-to-resolution (minutes) — waiting for setups costs session clock (45-min cap).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49,56,63,70,77').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||6);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const med=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);return s[Math.floor(s.length/2)];};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='s'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const mk=()=>({A:{w:0,n:0,t:[]},Bany:{w:0,n:0,t:[]},Bsame:{w:0,n:0,t:[]}});
  const acc={IS:mk(),OOS:mk()}; let totalLosses=0, allResolved=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    // per-asset arrays + signal lists (signal = valid 10x20 entry, any outcome) with outcome + settle time
    const D={};   // id -> {cl, fromArr, sigs:[{from, settleFrom, win}]}
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80){D[id]=null;continue;}
      const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      const sigs=[];
      for(let i=60;i<arr.length-1;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue;
        sigs.push({from:arr[i].from, settleFrom:arr[i].from+60, win:(dir==='HIGHER')===(cl[i+1]>cl[i]), i});
      }
      D[id]={cl, fromMap:new Map(arr.map((c,ix)=>[c.from,ix])), sigs};
    }
    const allSigs=[]; for(const id of IDS) if(D[id]) for(const s of D[id].sigs) allSigs.push({...s, id}); allSigs.sort((a,b)=>a.from-b.from);
    // walk losses
    for(const id of IDS){ if(!D[id])continue; const {cl,fromMap,sigs}=D[id];
      for(const s of sigs){ if(s.win) continue; totalLosses++;
        const i=s.i, fromT=s.from;
        // A: immediate seq2 ladder, same asset, all-steps-data required (censoring-safe)
        let resA=null;
        { let ok=true; for(let r=0;r<4;r++){ const Te=fromT+120*(r+1); if(!fromMap.has(Te)||!fromMap.has(Te+60)){ok=false;break;} }
          if(ok){ resA={wiped:true,mins:8};
            // orig dir of the LOST entry: reconstruct from settle move (entry lost => market moved opposite entry dir)
            const lostUp=cl[fromMap.get(fromT)+1]>cl[fromMap.get(fromT)];
            const origDir=lostUp?'LOWER':'HIGHER';   // entry dir was opposite the move
            for(let r=0;r<4;r++){ const ei=fromMap.get(fromT+120*(r+1)), si=ei+1;
              if(cl[si]===cl[ei]) continue;
              const dir=r%2===0?(origDir==='HIGHER'?'LOWER':'HIGHER'):origDir;
              if((dir==='HIGHER')===(cl[si]>cl[ei])){ resA={wiped:false,mins:2*(r+1)+1}; break; } } } }
        // B: chain next signals (any / same asset), every leg must settle before the next can be taken
        function chainB(filterId){ let t=s.settleFrom+60; let legs=0;
          while(legs<4){ const nxt=allSigs.find(x=>x.from>=t&&(filterId==null||x.id===filterId));
            if(!nxt) return null;                                    // ran out -> unresolved
            legs++; if(nxt.win) return {wiped:false,mins:(nxt.from+120-fromT)/60};
            t=nxt.settleFrom+60; }
          return {wiped:true,mins:null}; }
        const resBany=chainB(null), resBsame=chainB(id);
        if(resA&&resBany&&resBsame){ allResolved++;
          A.A.n++; if(resA.wiped)A.A.w++; else A.A.t.push(resA.mins);
          A.Bany.n++; if(resBany.wiped)A.Bany.w++; else A.Bany.t.push(resBany.mins);
          A.Bsame.n++; if(resBsame.wiped)A.Bsame.w++; else A.Bsame.t.push(resBsame.mins); }
      }
    }
  }
  const fmt=(x)=>`${x.n?(x.w/x.n*100).toFixed(2):'--'}%±${ci(x.w,x.n).toFixed(2)}`;
  console.log(`\n=== IMMEDIATE seq2 vs SIGNAL-BASED recovery · ${totalLosses} losses, ${allResolved} with all 3 modes resolved (paired) ===`);
  for(const [lab,A] of [['IS (first '+ISWINS+' windows)',acc.IS],['OOS (rest)',acc.OOS]]){
    console.log(`\n${lab}  (n=${A.A.n} paired losses)`);
    console.log(`  mode                       | L5 wipe         | median mins to recover`);
    console.log(`  ---------------------------|-----------------|------------------------`);
    console.log(`  A  immediate seq2 (same)   | ${fmt(A.A).padEnd(15)} | ${med(A.A.t)}`);
    console.log(`  B  next signal (any asset) | ${fmt(A.Bany).padEnd(15)} | ${med(A.Bany.t)}`);
    console.log(`  B  next signal (same asset)| ${fmt(A.Bsame).padEnd(15)} | ${med(A.Bsame.t)}`);
  }
  console.log(`\nPaired on identical losses — wipe is per-streak. Time matters: the 45-min cap eats slow recoveries.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
