// HARNESS VALIDATION — proves the backtest measures WR correctly and quantifies known imperfections.
// Control signals with KNOWN answers:
//   PEEK (bet the actual next move)        -> must be ~100%   (confirms win-condition wiring)
//   ANTI-PEEK (bet against it)             -> must be ~0%
//   NULL (random direction)               -> must be ~50%   (confirms no hidden bias)
//   BIASED-58 (correct w.p. 0.58)         -> must be ~58%   (confirms injected edge is recovered)
// Plus: GAP AUDIT (% of next-candles that are NOT the contiguous +60s bar) and its impact on WR,
// and a NOISE-SLICING demo (bucket the NULL signal by ATR terciles -> shows noise makes 47-53% "winners").
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const BLOCKS = Number(process.env.BLOCKS || 12), OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);
const wr=(W,L)=>{ const N=W+L; return {N, pct:N?W/N*100:0, ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand = {}; for (const id in ASSETS) cand[id] = new Map(); const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close}); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  const nowSec=Math.floor(Date.now()/1000); const baseTo=nowSec-OFFSET_DAYS*86400; let rn=0;
  for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of Object.keys(ASSETS)){ const rid='vh'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,6000));

  // decision points: entryC=close[i], nextC=close[i+1], gapOK = i+1 is the contiguous +60s bar
  const pts=[]; let pairs=0, contig=0;
  // simple deterministic ATR(14)% for the noise-slicing demo
  const TR=(c,p)=> p?Math.max(c.h-c.l,Math.abs(c.h-p.c),Math.abs(c.l-p.c)):c.h-c.l;
  for(const id of Object.keys(ASSETS)){
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<70) continue;
    const tr=arr.map((c,i)=>TR(c,arr[i-1]));
    for(let i=14;i<arr.length-1;i++){
      pairs++; const gapOK = arr[i+1].from-arr[i].from===60; if(gapOK) contig++;
      let atr=0; for(let k=i-13;k<=i;k++) atr+=tr[k]; atr/=14;
      pts.push({entryC:arr[i].c, nextC:arr[i+1].c, up:arr[i+1].c>arr[i].c, tie:arr[i+1].c===arr[i].c, gapOK, atrp:atr/arr[i].c});
    }
  }
  const N=pts.length;
  const run=(dirFn, filt)=>{ let W=0,L=0,T=0; for(const p of pts){ if(filt&&!filt(p))continue; if(p.tie){T++;continue;} const up=dirFn(p)==='HIGHER'; if(up===p.up)W++;else L++; } return {W,L,T}; };
  const line=(name,r,expect)=>{ const s=wr(r.W,r.L); console.log(`${name.padEnd(26)} | ${String(s.N).padStart(7)} | ${s.pct.toFixed(2).padStart(6)}% | ±${s.ci.toFixed(2)} | expect ${expect}`); };

  console.log(`\n=== HARNESS VALIDATION ${OFFSET_DAYS?`[${OFFSET_DAYS}d back]`:''} ===`);
  console.log(`decision points: ${N} · candle pairs: ${pairs}`);
  console.log(`\n--- GAP AUDIT ---`);
  console.log(`contiguous (+60s) next-candle: ${contig}/${pairs} = ${(contig/pairs*100).toFixed(2)}%`);
  console.log(`NON-contiguous (gap) pairs:    ${pairs-contig} = ${((pairs-contig)/pairs*100).toFixed(2)}%  <- these mis-measure the trade live`);

  console.log(`\n--- CONTROL SIGNALS (known answers) ---`);
  console.log('signal                     |   trades |  raw WR | ±CI   | sanity');
  console.log('---------------------------|----------|---------|-------|--------');
  line('PEEK (bet actual move)',     run(p=> p.up?'HIGHER':'LOWER'),   '~100%');
  line('ANTI-PEEK (bet against)',    run(p=> p.up?'LOWER':'HIGHER'),   '~0%');
  line('NULL (random dir)',          run(()=> Math.random()<0.5?'HIGHER':'LOWER'), '~50%');
  line('BIASED-58 (correct p=.58)',  run(p=> (Math.random()<0.58? (p.up?'HIGHER':'LOWER') : (p.up?'LOWER':'HIGHER'))), '~58%');

  console.log(`\n--- GAP IMPACT (PEEK & NULL, all vs gaps-excluded) ---`);
  const peekAll=wr(...[run(p=>p.up?'HIGHER':'LOWER')].map(r=>[r.W,r.L]).flat());
  const peekNG =wr(...[run(p=>p.up?'HIGHER':'LOWER', p=>p.gapOK)].map(r=>[r.W,r.L]).flat());
  console.log(`PEEK  all=${peekAll.pct.toFixed(2)}%  gaps-excluded=${peekNG.pct.toFixed(2)}%   (PEEK<100% only because of ties at gaps)`);
  const r1=run(()=>Math.random()<0.5?'HIGHER':'LOWER'), r2=run(()=>Math.random()<0.5?'HIGHER':'LOWER', p=>p.gapOK);
  console.log(`NULL  all=${wr(r1.W,r1.L).pct.toFixed(2)}%  gaps-excluded=${wr(r2.W,r2.L).pct.toFixed(2)}%`);

  console.log(`\n--- NOISE-SLICING DEMO: bucket the NULL (random) signal by ATR terciles ---`);
  const atrs=pts.map(p=>p.atrp).sort((a,b)=>a-b); const c1=atrs[Math.floor(N/3)], c2=atrs[Math.floor(2*N/3)];
  const T=[[0,0],[0,0],[0,0]];
  for(const p of pts){ if(p.tie)continue; const bk=p.atrp<=c1?0:p.atrp<=c2?1:2; const up=(Math.random()<0.5); if(up===p.up)T[bk][0]++;else T[bk][1]++; }
  ['T1 low vol','T2 mid','T3 high vol'].forEach((nm,b)=>{ const s=wr(T[b][0],T[b][1]); console.log(`  ${nm.padEnd(12)} | ${String(s.N).padStart(6)} | ${s.pct.toFixed(2)}% ±${s.ci.toFixed(2)}`); });
  console.log(`  ^ pure noise — yet the terciles spread and one "wins" by chance, exactly like the real buckets.`);
  console.log(`\n(PEEK~100 + ANTI~0 = win-logic correct · NULL~50 = no bias · BIASED~58 = edge recovered if real)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
