// RESEARCH: seq4 recovery at N = 2 / 3 / 4 opposite candles, CORRECTED timing. BB20,K2 losses, L6 (5 legs), IS/OOS.
// seq4(N): wait until N consecutive candles run OPPOSITE to the recovery dir; the Nth (last) = signal → bet dir on the NEXT candle.
//   In index terms: find signal candle s where [s-N+1..s] all opposite, then settle(s)=close[s]→close[s+1]. Loss → search next window from s+2.
// No re-anchor modelled (pure same-asset wait). seq3 shown as reference. Report wipe rate + median candles-to-resolve + incompletes.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=5; const LIMIT_FWD=300;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const med=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);return s[Math.floor(s.length/2)];};
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='r'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const settle=(C,k,dir)=>{if(k+1>=C.length)return null;const ce=C[k],cs=C[k+1];if(cs===ce)return 'tie';return((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const colAt=(O,C,k)=>{const o=O[k],c=C[k];return c>o?'GREEN':c<o?'RED':'DOJI';};
  function seq3(C,i,D){ for(let r=1;r<=RECLEGS;r++){ const dir=r===1?opp(D):D; const res=settle(C,i+2*r,dir); if(res==null)return {inc:true}; if(res==='tie')continue; if(res==='win')return {wiped:false,cd:2*r}; } return {wiped:true,cd:2*RECLEGS}; }
  function seq4(O,C,i,D,N){ const want=D==='HIGHER'?'RED':'GREEN'; const n=C.length; let s=i+1,legs=0; const LIM=i+LIMIT_FWD;
    while(legs<RECLEGS && s<n-1 && s<=LIM){ let all=s>=N-1; if(all)for(let k=0;k<N;k++){ if(colAt(O,C,s-k)!==want){all=false;break;} }
      if(all){ const ce=C[s],cs=C[s+1]; if(cs===ce){ s+=2; continue; } legs++; if((D==='HIGHER')===(cs>ce))return {wiped:false,cd:s+1-i}; s+=2; } else s++; }
    if(legs>=RECLEGS)return {wiped:true,cd:s-i}; return {inc:true}; }
  const KEYS=['seq3','c2','c3','c4'];
  const mk=()=>{const o={};for(const k of KEYS)o[k]={w:0,n:0,cd:[]};return o;}; const acc={IS:mk(),OOS:mk()}; let totalLoss=0, skip=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK);
      for(let i=20;i<C.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(settle(C,i,dir)!=='loss')continue; totalLoss++;
        const r3=seq3(C,i,dir), c2=seq4(O,C,i,dir,2), c3=seq4(O,C,i,dir,3), c4=seq4(O,C,i,dir,4);
        if(r3.inc||c2.inc||c3.inc||c4.inc){ skip++; continue; }
        for(const [k,r] of [['seq3',r3],['c2',c2],['c3',c3],['c4',c4]]){ A[k].n++; if(r.wiped)A[k].w++; else A[k].cd.push(r.cd); }
      }
    }
  }
  const wr=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)} (n=${N})`;
  const lab={seq3:'seq3 (ref)',c2:'seq4 N=2',c3:'seq4 N=3',c4:'seq4 N=4'};
  console.log(`\n=== seq4 by candle count · CORRECTED timing · BB20,K2 losses · L6 · ${totalLoss} losses (${skip} skipped) ===\n`);
  for(const [tag,A] of [['IS',acc.IS],['OOS',acc.OOS]]){ console.log(tag);
    for(const k of KEYS) console.log(`  ${lab[k].padEnd(11)} wipe ${wr(A[k].w,A[k].n)}  · median candles-to-recover ${med(A[k].cd)}`);
    console.log(''); }
  console.log('COMBINED');
  for(const k of KEYS){ const W=acc.IS[k].w+acc.OOS[k].w,N=acc.IS[k].n+acc.OOS[k].n; console.log(`  ${lab[k].padEnd(11)} wipe ${wr(W,N)}`); }
  console.log(`\nFewer candles = faster signal (less stall) but enters more often. Lower wipe + IS/OOS-consistent = better. Variance not EV.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
