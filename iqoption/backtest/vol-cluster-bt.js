// Does the GENERIC "past price predicts volatility, not direction" hold on THESE IQ Option assets?
// For each asset: autocorrelation of SIGNED returns (direction) vs ABSOLUTE returns (volatility) at several lags,
// plus volatility persistence P(next candle 'big' | current 'big'), big = top-third |return|. Two windows.
// Expect (if real-market-like): signed-AC ~0 (direction random) but abs-AC >> 0 and persistence > 33% (vol clusters).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7);
function autocorr(x, lag){ const n=x.length-lag; if(n<10) return null; let mx=0; for(const v of x)mx+=v; mx/=x.length;
  let num=0,den=0; for(let i=0;i<x.length;i++){ den+=(x[i]-mx)**2; } for(let i=0;i<n;i++){ num+=(x[i]-mx)*(x[i+lag]-mx); }
  return den?num/den:null; }
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cur[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cur[id].set(c.from,c.close); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of IDS) c[id]=new Map(); cur=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='vc'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);

  function metrics(win){ const out={};
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]);
      const r=[]; for(let i=1;i<arr.length;i++){ if(arr[i][0]-arr[i-1][0]!==60)continue; const x=(arr[i][1]-arr[i-1][1])/arr[i-1][1]; r.push(x); }
      const ab=r.map(Math.abs);
      const sortedAb=[...ab].sort((a,b)=>a-b); const thr=sortedAb[Math.floor(sortedAb.length*2/3)]||0; // top-third threshold
      const big=ab.map(v=>v>thr?1:0); const base=big.reduce((a,b)=>a+b,0)/big.length;
      let bb=0,bn=0; for(let i=0;i<big.length-1;i++){ if(big[i]){ bn++; if(big[i+1])bb++; } }
      out[id]={ sAC1:autocorr(r,1), aAC1:autocorr(ab,1), aAC5:autocorr(ab,5), aAC10:autocorr(ab,10), aAC30:autocorr(ab,30), persist:bn?bb/bn*100:null, base:base*100, n:r.length };
    } return out;
  }
  const M1=metrics(W1), M2=metrics(W2);
  console.log(`\n=== VOLATILITY-CLUSTERING TEST · W1 now / W2 ${OOS_OFFSET}d ===`);
  console.log(`(signed-AC = direction memory, want ~0 · abs-AC = volatility memory, want >>0 · persist = P(big|big) vs base 33%)\n`);
  console.log('asset    | signed-AC1   | abs-AC1 (W1/W2)   | abs-AC10    | abs-AC30   | P(big|big) vs base');
  console.log('---------|--------------|-------------------|-------------|------------|-------------------');
  const f=v=>v==null?' n/a ':(v>=0?'+':'')+v.toFixed(3);
  for(const id of IDS){ const a=M1[id],b=M2[id];
    console.log(`${ASSETS[id].padEnd(8)} | ${f(a.sAC1).padStart(7)}/${f(b.sAC1).padStart(6)} | ${(f(a.aAC1)+'/'+f(b.aAC1)).padEnd(17)} | ${f(a.aAC10).padStart(7)}     | ${f(a.aAC30).padStart(6)}     | ${a.persist.toFixed(1)}% vs ${a.base.toFixed(0)}%`);
  }
  console.log(`\nInterpretation: if signed-AC1 ≈ 0 but abs-AC1 is clearly positive and persist > base, then on THIS data`);
  console.log(`past price predicts VOLATILITY but not DIRECTION — confirming the generic claim for these IQ assets.`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
