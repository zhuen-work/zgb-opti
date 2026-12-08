// RESEARCH: BB-breakout entry win-rate by RUN LENGTH (consecutive same-dir candles ending at the breakout candle).
// Isolates the momentum-run filter: for each BB(20,2) breakout, count the run (GREEN for HIGHER, RED for LOWER),
// bucket by exact run length 1..7+ and by useful ranges, show WR + IS/OOS. Helps pick BB_RUN_MIN/MAX.
// No expand/nodrop here — pure run effect. Settles close[i]->close[i+1]. breakeven 53.2%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 1978:'SOL/USD', 2452:'OpenAI', 76:'EUR/USD' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2; const N=20;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n,k){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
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
  const colAt=(O,C,k)=>{const o=O[k],c=C[k];return c>o?'GREEN':c<o?'RED':'DOJI';};
  const mk=()=>({W:0,n:0});
  const exact={}; for(let r=1;r<=7;r++)exact[r]=mk(); exact['8+']=mk();
  const IS={}, OOS={}; for(let r=1;r<=7;r++){IS[r]=mk();OOS[r]=mk();} IS['8+']=mk();OOS['8+']=mk();
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,N,BBK);
      for(let i=N;i<C.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue;
        let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(C[i+1]===C[i])continue; const won=(dir==='HIGHER')===(C[i+1]>C[i]);
        const want=dir==='HIGHER'?'GREEN':'RED'; let run=0; for(let k=0;i-k>=0;k++){ if(colAt(O,C,i-k)===want)run++; else break; }
        const key = run>=8?'8+':run; if(!exact[key])continue;
        exact[key].n++; if(won)exact[key].W++;
        const tgt=isIS?IS:OOS; tgt[key].n++; if(won)tgt[key].W++;
      }
    }
  }
  const pc=A=>A.n?(100*A.W/A.n).toFixed(1):'--';
  console.log(`\n=== BB(20,2) breakout WR by RUN LENGTH · full history · breakeven 53.2% ===\n`);
  console.log(`  run    entries   win%        IS / OOS`);
  let tot=0; for(const k of [1,2,3,4,5,6,7,'8+']) tot+=exact[k].n;
  for(const k of [1,2,3,4,5,6,7,'8+']){ const A=exact[k]; if(!A.n)continue;
    console.log(`  ${String(k).padStart(3)}    ${String(A.n).padStart(6)}   ${pc(A)}%±${ci(A.W,A.n).toFixed(1)}   ${pc(IS[k])}% / ${pc(OOS[k])}%`);
  }
  // cumulative ranges
  const rng=(lo,hi)=>{let W=0,n=0; for(const k of [1,2,3,4,5,6,7,'8+']){ const r=(k==='8+')?8:k; if(r>=lo&&r<=hi){W+=exact[k].W;n+=exact[k].n;} } return {W,n};};
  console.log(`\n  --- ranges (pick BB_RUN_MIN/MAX) ---`);
  for(const [lo,hi,lab] of [[1,99,'all (no filter)'],[2,99,'2+'],[3,99,'3+'],[2,3,'2-3'],[2,4,'2-4'],[3,4,'3-4 (CURRENT)'],[3,5,'3-5'],[4,5,'4-5'],[4,6,'4-6'],[5,99,'5+']]){
    const A=rng(lo,hi); if(!A.n)continue; console.log(`  ${lab.padEnd(16)} ${String(A.n).padStart(6)}   ${A.n?(100*A.W/A.n).toFixed(1):'--'}%±${ci(A.W,A.n).toFixed(2)}`);
  }
  console.log(`\n(higher run = more momentum-extended before entry. Look for the best WR range with enough n.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
