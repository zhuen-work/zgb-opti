// RESEARCH: "seq0" recovery (continue on a NEW setup) vs current same-asset seq2, for BB-breakout, at L6.
// seq0: after a loss, each recovery leg = the NEXT BB-breakout signal (bet ITS breakout direction), martingale-staked,
//   until win or 5 recovery losses (L6 wipe). Pure signal-chaining — fresh momentum entry every leg, different assets.
// seq2 (current): same asset, alternate dir (oppD,D,oppD,D,oppD), every-other-candle, until win or 5 losses.
// Compare wipe rate + median minutes-to-resolve, on the SAME set of BB losses. L6 = 5 recovery legs (MAXLEGS-1).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=Number(process.env.BBK||2);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=Number(process.env.RECLEGS||5); // L6 = 5 recovery legs
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='z'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const settle=(M,Te,dir)=>{const ce=M.get(Te),cs=M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return ((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const acc={IS:mk(),OOS:mk()}; let totalLoss=0;
  function mk(){return {s2W:0,s2N:0,s0W:0,s0N:0,s0T:[]};}
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    const cmap={}; for(const id of IDS){ cmap[id]=new Map(); for(const [from,v] of win[id]) cmap[id].set(from,v.c); }
    const allSigs=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<40)continue;
      const cl=arr.map(c=>c.c); const B=bb(cl,20,BBK);
      for(let i=20;i<arr.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(cl[i]>B.U[i])dir='HIGHER'; else if(cl[i]<B.L[i])dir='LOWER'; if(!dir)continue; allSigs.push({from:arr[i].from, asset:id, dir}); } }
    allSigs.sort((a,b)=>a.from-b.from);
    // index for fast "next signal after t"
    const sigFroms=allSigs.map(s=>s.from);
    const nextIdx=(t)=>{ let lo=0,hi=allSigs.length; while(lo<hi){const m=(lo+hi)>>1; if(sigFroms[m]>t)hi=m; else lo=m+1;} return lo; };
    for(const s of allSigs){ const M=cmap[s.asset]; if(settle(M,s.from,s.dir)!=='loss')continue; totalLoss++; const D=s.dir;
      // ---- CURRENT seq2: same asset, alternate, RECLEGS legs every-other-candle ----
      { let wiped=true, inc=false; for(let r=0;r<RECLEGS;r++){ const rr=settle(M,s.from+120*(r+1), r%2===0?opp(D):D); if(rr==null){inc=true;break;} if(rr==='tie')continue; if(rr==='win'){wiped=false;break;} }
        if(!inc){ A.s2N++; if(wiped)A.s2W++; } }
      // ---- seq0: chain next BB signals, bet each signal's OWN breakout dir, RECLEGS legs ----
      { let wiped=true, inc=false, mins=0, t=s.from+60; let placed=0;
        while(placed<RECLEGS){ let k=nextIdx(t); if(k>=allSigs.length){inc=true;break;} const sg=allSigs[k]; const rr=settle(cmap[sg.asset],sg.from,sg.dir);
          if(rr==null){inc=true;break;} if(rr==='tie'){ t=sg.from; continue; }  // skip tie, find next signal
          placed++;
          if(rr==='win'){ wiped=false; mins=(sg.from+60-s.from)/60; break; }
          t=sg.from+60; }
        if(!inc){ if(wiped)mins=(t-s.from)/60; A.s0N++; if(wiped)A.s0W++; else A.s0T.push(mins); } }
    }
  }
  const wr=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)} (n=${N})`;
  console.log(`\n=== seq0 (new-setup chain) vs seq2 (same-asset) · BB-breakout · L6 (${RECLEGS} recov legs) · ${totalLoss} losses ===`);
  for(const [lab,A] of [['IS',acc.IS],['OOS',acc.OOS]]){
    console.log(`\n${lab}`);
    console.log(`  seq2 same-asset (current): wipe ${wr(A.s2W,A.s2N)}  · ~2 min/leg (every-other-candle)`);
    console.log(`  seq0 new-setup chain:      wipe ${wr(A.s0W,A.s0N)}  · median resolve ${med(A.s0T).toFixed(1)} min`);
  }
  console.log(`\nLower wipe = better. seq0 chains fresh breakout signals (de-correlated, momentum) but waits for them (slower).`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
