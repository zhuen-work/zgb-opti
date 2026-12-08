// RESEARCH: ENTRY win-rate per asset under the CURRENT config (K1 band + colour-run 3-4 + 3σ exhaustion + expand),
// across a BROAD asset list (current 9 + all the ones we've used before). TODAY by default; sorted by WR.
// Entry-level only (no recovery/ladder) — measures signal quality per asset to inform which to keep/swap.
const { chromium } = require('playwright-core');
const ASSETS = {
  1941:'ETH/USD', 1978:'SOL/USD', 2048:'AUS200', 2093:'GER30/UK100', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2436:'USD/PHP', 2452:'OpenAI',  // CURRENT 9
  1857:'XAUUSD', 1973:'US30', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 76:'EUR/USD', 2439:'USD/BDT', 1859:'USOUSD', 79:'EUR/JPY'  // historical / removed
};
const CURRENT = new Set([1941,1978,2048,2093,2299,2432,2434,2436,2452]);
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16);
const TODAY=process.env.TODAY!=='0'; const OFFSETS=TODAY?[0]:(process.env.OFFSETS||'0,7,14,21,28').split(',').map(Number);
const BB_K=Number(process.env.BB_K||1), BB_KE=Number(process.env.BB_K_EXHAUST||3), N=20;
const RMIN=Number(process.env.BB_RUN_MIN||3), RMAX=Number(process.env.BB_RUN_MAX||4), BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003);
const EXPAND=process.env.BB_EXPAND!=='0';
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
function bandAt(C,i,K){ if(i<N-1)return null; let s=0; for(let j=i-N+1;j<=i;j++)s+=C[j]; const m=s/N; let v=0; for(let j=i-N+1;j<=i;j++)v+=(C[j]-m)**2; const sd=Math.sqrt(v/N); return {m,sd,up:m+K*sd,lo:m-K*sd,w:m>0?(K*sd)/m:0}; }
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
      await new Promise(r=>setTimeout(r,120));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const colAt=(O,C,k)=>{const o=O[k],c=C[k];return c>o?'GREEN':c<o?'RED':'DOJI';};
  const nowMs=Date.now(); const todayStart=Math.floor((Math.floor((nowMs+8*3600*1000)/86400000)*86400000-8*3600*1000)/1000);
  const agg={}; for(const id of IDS)agg[id]={W:0,n:0};
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]);
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],o:e[1].o,c:e[1].c})); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o);
      for(let i=N;i<C.length-1;i++){ if(TODAY&&arr[i].from<todayStart)continue;
        const bd=bandAt(C,i,BB_K); if(!bd||bd.w<BB_MIN_WIDTH)continue;
        let dir=null; if(C[i]>bd.up)dir='HIGHER'; else if(C[i]<bd.lo)dir='LOWER'; if(!dir)continue;
        if(BB_KE>0){ const exh=dir==='HIGHER'?(C[i]>bd.m+BB_KE*bd.sd):(C[i]<bd.m-BB_KE*bd.sd); if(exh)continue; }
        const want=dir==='HIGHER'?'GREEN':'RED'; let run=0; for(let k=0;i-k>=0;k++){ if(colAt(O,C,i-k)===want)run++; else break; } if(run<RMIN||run>RMAX)continue;
        if(EXPAND){ const b3=bandAt(C,i-3,BB_K); if(!b3)continue; const bwN=(2*BB_K*bd.sd)/bd.m, bw3=b3.m>0?(2*BB_K*b3.sd)/b3.m:0; if(!(bwN>bw3))continue; }
        if(C[i+1]===C[i])continue; const won=(dir==='HIGHER')===(C[i+1]>C[i]);
        agg[id].n++; if(won)agg[id].W++; }
    }
  }
  console.log(`\n=== ASSET SCREEN · current config (K${BB_K} + colour-run ${RMIN}-${RMAX} + exh ${BB_KE}σ + expand ${EXPAND?'on':'off'}) · ${TODAY?'TODAY':'full hist'} · breakeven 53.2% (OpenAI 51.5%) ===\n`);
  console.log(`  ${'asset'.padEnd(13)} ${'entries'.padStart(8)} ${'win%'.padStart(9)}   in-set?`);
  const rows=IDS.map(id=>({id,nm:ASSETS[id],W:agg[id].W,n:agg[id].n})).filter(x=>x.n>0).sort((a,b)=>(b.W/b.n)-(a.W/a.n));
  for(const r of rows){ const wr=100*r.W/r.n; console.log(`  ${r.nm.padEnd(13)} ${String(r.n).padStart(8)}   ${wr.toFixed(1)}%±${ci(r.W,r.n).toFixed(1).padStart(4)}   ${CURRENT.has(r.id)?'✅ current':''}`); }
  console.log(`\n(sorted best→worst. Same ~50% no-edge caveat — use only to spot which assets ran hot/cold today, and whether any non-current asset clearly beats a current one.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
