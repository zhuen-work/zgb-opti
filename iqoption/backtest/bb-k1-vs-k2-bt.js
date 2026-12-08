// RESEARCH: BB breakout entry WR — K=1 vs K=2, with both run-filter types (colour-based old vs band-based new).
// Buckets (run 3-4 each), full history, IS/OOS:
//   K2-colour  = PREVIOUS live config (K=2, run = 3-4 same-colour candles)
//   K2-band    = K=2 with the new band-based run (3-4 candles outside their own band)
//   K1-band    = NEW live config (K=1, run = 3-4 candles each closed outside the 1σ band)
//   K1-colour  = K=1 with the old colour run (reference)
// Settles close[i]->close[i+1]. breakeven 53.2%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 1978:'SOL/USD', 2452:'OpenAI', 76:'EUR/USD' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const N=20;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RMIN=Number(process.env.BB_RUN_MIN||3), RMAX=Number(process.env.BB_RUN_MAX||4);
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
// rolling BB at index i over closes C with K
function bandAt(C,i,K){ if(i<N-1)return null; let s=0; for(let j=i-N+1;j<=i;j++)s+=C[j]; const m=s/N; let v=0; for(let j=i-N+1;j<=i;j++)v+=(C[j]-m)**2; const sd=Math.sqrt(v/N); return {m,up:m+K*sd,lo:m-K*sd,w:m>0?(K*sd)/m:0}; }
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
  const mk=()=>({W:0,n:0,ISW:0,ISn:0,OOSW:0,OOSn:0});
  const acc={k2col:mk(),k2band:mk(),k1band:mk(),k1col:mk()};
  const add=(A,isIS,won)=>{A.n++;if(won)A.W++;if(isIS){A.ISn++;if(won)A.ISW++;}else{A.OOSn++;if(won)A.OOSW++;}};
  // colour run length ending at i
  const colRun=(O,C,i,want)=>{let r=0;for(let k=0;i-k>=0;k++){if(colAt(O,C,i-k)===want)r++;else break;}return r;};
  // band run: consecutive candles ending at i whose close is outside their own BB(20,K) band in dir
  const bandRun=(C,i,K,dir)=>{let r=0;for(let k=0;i-k>=0;k++){const idx=i-k;const bd=bandAt(C,idx,K);if(!bd)break;const out=dir==='HIGHER'?(C[idx]>bd.up):(C[idx]<bd.lo);if(out)r++;else break;}return r;};
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o);
      for(let i=N;i<C.length-1;i++){
        if(C[i+1]===C[i])continue; const up1=C[i+1]>C[i];
        for(const [K,colKey,bandKey] of [[2,'k2col','k2band'],[1,'k1col','k1band']]){
          const bd=bandAt(C,i,K); if(!bd||bd.w<BB_MIN_WIDTH)continue;
          let dir=null; if(C[i]>bd.up)dir='HIGHER'; else if(C[i]<bd.lo)dir='LOWER'; if(!dir)continue;
          const won=(dir==='HIGHER')===up1;
          const want=dir==='HIGHER'?'GREEN':'RED';
          const cr=colRun(O,C,i,want); if(cr>=RMIN&&cr<=RMAX) add(acc[colKey],isIS,won);
          const br=bandRun(C,i,K,dir); if(br>=RMIN&&br<=RMAX) add(acc[bandKey],isIS,won);
        }
      }
    }
  }
  const pc=A=>A.n?(100*A.W/A.n).toFixed(1):'--'; const pcS=(W,n)=>n?(100*W/n).toFixed(1):'--';
  console.log(`\n=== BB breakout entry WR · K=1 vs K=2 · run ${RMIN}-${RMAX} · full history · breakeven 53.2% ===\n`);
  console.log(`  config                        entries   win%          IS / OOS`);
  for(const [lab,key] of [['K2 colour-run (PREVIOUS live)','k2col'],['K2 band-run','k2band'],['K1 band-run (NEW live)','k1band'],['K1 colour-run','k1col']]){
    const A=acc[key]; console.log(`  ${lab.padEnd(28)} ${String(A.n).padStart(6)}   ${pc(A)}%±${ci(A.W,A.n).toFixed(2)}   ${pcS(A.ISW,A.ISn)}% / ${pcS(A.OOSW,A.OOSn)}%`);
  }
  console.log(`\n(K=1 = tighter 1σ bands → more breakouts. band-run = all run candles must be outside the band. None beats 53.2% = no edge, only frequency/quality differences.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
