// RESEARCH: seq1 vs seq2 vs seq3 (NEW: alt-once-then-same) recovery wipe rate, on BB20,K2 breakout losses, L6, IS/OOS.
// Same asset, every-other-candle: leg r (1..5) settles at entryFrom+120*r (= i+2r candles; correct live cadence).
//   seq1: D,D,D,D,D      seq2: oppD,D,oppD,D,oppD      seq3: oppD,D,D,D,D
// Wipe = all 5 recovery legs lose. Lower wipe = better (but EV ~equal — this is variance shape). 'tie' skips the leg.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=5; // L6 = 5 recovery legs
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const med=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);return s[Math.floor(s.length/2)];};
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='r'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const settle=(M,Te,dir)=>{const ce=M.get(Te),cs=M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return ((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  // dirFor(scheme, r, D): r is 1-indexed leg number
  const dirFor=(s,r,D)=> s==='seq1' ? D : s==='seq2' ? (r%2===1?opp(D):D) : /*seq3*/ (r===1?opp(D):D);
  const runScheme=(M,fromI,D,s)=>{ for(let r=1;r<=RECLEGS;r++){ const rr=settle(M, fromI+120*r, dirFor(s,r,D)); if(rr==null)return {inc:true}; if(rr==='tie')continue; if(rr==='win')return {wiped:false,leg:r}; } return {wiped:true}; };
  const mk=()=>({seq1:{w:0,n:0,L:[]},seq2:{w:0,n:0,L:[]},seq3:{w:0,n:0,L:[]}}); const acc={IS:mk(),OOS:mk()}; let totalLoss=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]); if(arr.length<40)continue; const M=win[id];
      const cl=arr.map(e=>e[1]); const B=bb(cl,20,BBK);
      for(let i=20;i<arr.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(cl[i]>B.U[i])dir='HIGHER'; else if(cl[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(settle(M,arr[i][0],dir)!=='loss')continue; totalLoss++;
        for(const s of ['seq1','seq2','seq3']){ const r=runScheme(M,arr[i][0],dir,s); if(r.inc)continue; A[s].n++; if(r.wiped)A[s].w++; else A[s].L.push(r.leg); }
      }
    }
  }
  const wr=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)} (n=${N})`;
  console.log(`\n=== recovery WIPE RATE · seq1 vs seq2 vs seq3 · BB20,K2 losses · L6 (${RECLEGS} legs) · ${totalLoss} losses ===`);
  console.log(`seq1=D,D,D,D,D · seq2=oppD,D,oppD,D,oppD · seq3=oppD,D,D,D,D (alt-once-then-same)\n`);
  for(const [lab,A] of [['IS',acc.IS],['OOS',acc.OOS]]){ console.log(lab);
    for(const s of ['seq1','seq2','seq3']) console.log(`  ${s} wipe ${wr(A[s].w,A[s].n)}  · median recover-leg ${med(A[s].L)}`);
    console.log('');
  }
  const tot={}; for(const s of ['seq1','seq2','seq3']) tot[s]={w:acc.IS[s].w+acc.OOS[s].w,n:acc.IS[s].n+acc.OOS[s].n};
  console.log('COMBINED'); for(const s of ['seq1','seq2','seq3']) console.log(`  ${s} wipe ${wr(tot[s].w,tot[s].n)}`);
  console.log(`\nLower wipe = lower variance (not higher EV). Weight IS/OOS consistency.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
