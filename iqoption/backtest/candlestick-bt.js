// Pure CANDLESTICK PATTERNS as standalone entries — no indicators, no MA/MACD/PSAR, no colour-combo gates.
// Each classic pattern fires its conventional direction; entry at the pattern's last candle close[i] -> settles close[i+1].
// Two independent windows (now / OOS_OFFSET back). A real edge must clear 53.5% (or its inverse clear it) in BOTH.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7), MINTR=Number(process.env.MINTR||150);
const B=c=>Math.abs(c.c-c.o), RNG=c=>c.h-c.l, UP=c=>c.c>c.o, DN=c=>c.c<c.o, UW=c=>c.h-Math.max(c.o,c.c), LW=c=>Math.min(c.o,c.c)-c.l;
// pattern fns: given (a=array, i=index) return 'HIGHER'/'LOWER'/null. i is the completing candle.
const PAT = {
  hammer:        (a,i)=>{ const c=a[i]; return RNG(c)>0 && B(c)<=0.35*RNG(c) && LW(c)>=2*B(c) && UW(c)<=B(c) ? 'HIGHER':null; },
  shootingStar:  (a,i)=>{ const c=a[i]; return RNG(c)>0 && B(c)<=0.35*RNG(c) && UW(c)>=2*B(c) && LW(c)<=B(c) ? 'LOWER':null; },
  marubozuBull:  (a,i)=>{ const c=a[i]; return RNG(c)>0 && UP(c) && B(c)>=0.9*RNG(c) ? 'HIGHER':null; },
  marubozuBear:  (a,i)=>{ const c=a[i]; return RNG(c)>0 && DN(c) && B(c)>=0.9*RNG(c) ? 'LOWER':null; },
  bullEngulf:    (a,i)=>{ const p=a[i-1],c=a[i]; return DN(p)&&UP(c)&&c.o<=p.c&&c.c>=p.o&&B(c)>B(p) ? 'HIGHER':null; },
  bearEngulf:    (a,i)=>{ const p=a[i-1],c=a[i]; return UP(p)&&DN(c)&&c.o>=p.c&&c.c<=p.o&&B(c)>B(p) ? 'LOWER':null; },
  bullHarami:    (a,i)=>{ const p=a[i-1],c=a[i]; return DN(p)&&UP(c)&&c.o>p.c&&c.c<p.o&&B(p)>2*B(c) ? 'HIGHER':null; },
  bearHarami:    (a,i)=>{ const p=a[i-1],c=a[i]; return UP(p)&&DN(c)&&c.o<p.c&&c.c>p.o&&B(p)>2*B(c) ? 'LOWER':null; },
  dojiRev:       (a,i)=>{ const c=a[i],p=a[i-1]; if(RNG(c)<=0||B(c)>0.1*RNG(c))return null; return UP(p)?'LOWER':(DN(p)?'HIGHER':null); },
  tweezerBottom: (a,i)=>{ const p=a[i-1],c=a[i]; return DN(p)&&UP(c)&&Math.abs(p.l-c.l)<=0.0003*c.c ? 'HIGHER':null; },
  tweezerTop:    (a,i)=>{ const p=a[i-1],c=a[i]; return UP(p)&&DN(c)&&Math.abs(p.h-c.h)<=0.0003*c.c ? 'LOWER':null; },
  threeWhite:    (a,i)=>{ const x=a[i-2],y=a[i-1],z=a[i]; return UP(x)&&UP(y)&&UP(z)&&z.c>y.c&&y.c>x.c ? 'HIGHER':null; },
  threeBlack:    (a,i)=>{ const x=a[i-2],y=a[i-1],z=a[i]; return DN(x)&&DN(y)&&DN(z)&&z.c<y.c&&y.c<x.c ? 'LOWER':null; },
  morningStar:   (a,i)=>{ const x=a[i-2],y=a[i-1],z=a[i]; return DN(x)&&B(y)<0.3*B(x)&&UP(z)&&z.c>(x.o+x.c)/2 ? 'HIGHER':null; },
  eveningStar:   (a,i)=>{ const x=a[i-2],y=a[i-1],z=a[i]; return UP(x)&&B(y)<0.3*B(x)&&DN(z)&&z.c<(x.o+x.c)/2 ? 'LOWER':null; },
};
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cur[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cur[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close}); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of IDS) c[id]=new Map(); cur=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='cs'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);
  function scan(win, name){ // returns {W,L} for pattern across all assets
    let W=0,L=0;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
      for(let i=2;i<arr.length-1;i++){ if(arr[i+1].from-arr[i].from!==60)continue; const dir=PAT[name](arr,i); if(!dir)continue;
        const e=arr[i].c,n=arr[i+1].c; if(n===e)continue; const won=(dir==='HIGHER')===(n>e); if(won)W++;else L++; } }
    return {W,L};
  }
  console.log(`\n=== CANDLESTICK PATTERNS (no indicators) · W1 now / W2 ${OOS_OFFSET}d · breakeven 53.5% ===\n`);
  console.log('pattern        | dir    | W1 win rate (n)   | W2 win rate (n)   | best both | clears BE?');
  console.log('---------------|--------|-------------------|-------------------|-----------|----------');
  const names=Object.keys(PAT);
  for(const nm of names){ const r1=scan(W1,nm), r2=scan(W2,nm); const a=wr(r1.W,r1.L), b=wr(r2.W,r2.L);
    if(a.N<MINTR&&b.N<MINTR){ console.log(`${nm.padEnd(14)} | thin  | ${(a.pct.toFixed(1)+'% ('+a.N+')').padEnd(17)} | ${(b.pct.toFixed(1)+'% ('+b.N+')').padEnd(17)} | (low sample)`); continue; }
    const dir = PAT[nm].toString().includes("'HIGHER':null")?'?':''; // not reliable; show conventional via first non-null
    // effective best (pattern dir or its inverse), require same direction both windows
    const same=Math.sign(a.pct-50)===Math.sign(b.pct-50);
    const eff1=Math.max(a.pct,100-a.pct), eff2=Math.max(b.pct,100-b.pct);
    const mode = !same?'mixed':(a.pct>50?'as-is':'INVERSE');
    const clears = same && eff1-a.ci>53.5 && eff2-b.ci>53.5;
    console.log(`${nm.padEnd(14)} | ${mode.padEnd(6)} | ${(a.pct.toFixed(1)+'% ('+a.N+')').padEnd(17)} | ${(b.pct.toFixed(1)+'% ('+b.N+')').padEnd(17)} | ${same?(Math.min(eff1,eff2).toFixed(1)+'%').padStart(8):'  --'.padStart(8)} | ${clears?'✅ YES':''}`);
  }
  console.log(`\n(win rate = conventional-direction hit-rate; "INVERSE" = pattern predicts the OPPOSITE (fade it))`);
  console.log(`(best both = weaker window's effective win rate · ✅ = clears 53.5% in BOTH windows after CI)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
