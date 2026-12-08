// CROSS-ASSET LEAD-LAG scan. Mechanism: does asset A's just-closed candle direction predict asset B's NEXT
// candle? At minute i close we know A.up[i] (= A.close[i] > A.close[i-1]); bet B for i->i+1. Aligned by timestamp.
// Scans all 90 ordered pairs over TWO independent windows (W1 now, W2 = OOS_OFFSET days back). A real edge must
// show the SAME-direction deviation (follow or fade) in BOTH windows with size. Self-pairs = autocorr sanity (~50%).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS = Object.keys(ASSETS);
const BLOCKS = Number(process.env.BLOCKS || 16);
const OOS_OFFSET = Number(process.env.OOS_OFFSET || 10);
const MIN_TRADES = Number(process.env.MIN_TRADES || 400);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let curCand=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!curCand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) curCand[id].set(c.from,c.close); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(offsetDays){
    const c={}; for(const id of IDS) c[id]=new Map(); curCand=c;
    const baseTo=Math.floor(Date.now()/1000)-offsetDays*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='ll'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } }
    await new Promise(r=>setTimeout(r,6000));
    const out={}; for(const id of IDS) out[id]=c[id]; return out;   // Map(from->close) per id
  }
  console.log('fetching window 1 (now)...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d back)...`); const W2=await grab(OOS_OFFSET);

  function pairWR(cmA, cmB){ // A predicts B (follow). returns {W,L}
    let W=0,L=0;
    for(const [f,ac] of cmA){ const ap=cmA.get(f-60), be=cmB.get(f), bn=cmB.get(f+60);
      if(ap===undefined||be===undefined||bn===undefined) continue;
      if(bn===be) continue;
      const aUp=ac>ap, bUp=bn>be;
      if(aUp===bUp)W++;else L++; }
    return {W,L};
  }
  const wrp=(W,L)=>{ const N=W+L; return {N, wr:N?W/N*100:0, ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
  // compute all ordered pairs across both windows
  const rows=[];
  for(const a of IDS) for(const b of IDS){
    const p1=pairWR(W1[a],W1[b]), p2=pairWR(W2[a],W2[b]);
    const r1=wrp(p1.W,p1.L), r2=wrp(p2.W,p2.L);
    if(r1.N<MIN_TRADES||r2.N<MIN_TRADES) continue;
    const d1=r1.wr-50, d2=r2.wr-50;
    const consistent = Math.sign(d1)===Math.sign(d2);   // same direction (follow or fade) both windows
    const edge = consistent ? Math.min(Math.abs(d1),Math.abs(d2)) : 0;  // weakest of the two when consistent
    rows.push({a,b,self:a===b,r1,r2,d1,d2,consistent,edge});
  }
  // (1) self-pair autocorr sanity
  console.log(`\n=== CROSS-ASSET LEAD-LAG · W1 now / W2 ${OOS_OFFSET}d back · ${rows.length} pairs w/ >=${MIN_TRADES} trades each window ===`);
  console.log(`\n--- self-pairs (own autocorrelation — sanity, expect ~50%) ---`);
  console.log('asset->self        | W1 WR (n)        | W2 WR (n)');
  console.log('-------------------|------------------|------------------');
  for(const r of rows.filter(x=>x.self)) console.log(`${(ASSETS[r.a]+'->'+ASSETS[r.b]).padEnd(18)} | ${(r.r1.wr.toFixed(1)+'% ('+r.r1.N+')').padEnd(16)} | ${(r.r2.wr.toFixed(1)+'% ('+r.r2.N+')')}`);

  // (2) top cross-pairs by consistent edge (follow if WR>50, FADE if WR<50)
  const cross=rows.filter(x=>!x.self).sort((x,y)=>y.edge-x.edge);
  console.log(`\n--- TOP cross-pairs by CONSISTENT deviation (both windows same direction) ---`);
  console.log('A -> B (predict B)         | mode  | W1 WR (n)        | W2 WR (n)        | min|dev| | both>BE?');
  console.log('---------------------------|-------|------------------|------------------|----------|--------');
  for(const r of cross.slice(0,20)){
    const mode = r.consistent ? (r.d1>0?'follow':'fade') : '--';
    const eff1 = r.d1>0?r.r1.wr:100-r.r1.wr, eff2 = r.d2>0?r.r2.wr:100-r.r2.wr;  // effective WR if you trade the mode
    const bothBE = r.consistent && (eff1-r.r1.ci>53.5) && (eff2-r.r2.ci>53.5);
    console.log(`${(ASSETS[r.a]+' -> '+ASSETS[r.b]).padEnd(26)} | ${mode.padEnd(5)} | ${(r.r1.wr.toFixed(1)+'% ('+r.r1.N+')').padEnd(16)} | ${(r.r2.wr.toFixed(1)+'% ('+r.r2.N+')').padEnd(16)} | ${(r.edge.toFixed(1)+'pt').padStart(8)} | ${bothBE?'✅ YES':''}`);
  }
  console.log(`\n(mode = trade B same dir as A [follow] or opposite [fade]; effective WR = that mode's hit-rate)`);
  console.log(`(✅ = effective WR clears 53.5% breakeven in BOTH windows after CI — a real lead-lag edge)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
