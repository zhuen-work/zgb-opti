// FRACTAL BREAKOUT (Bill Williams 5-bar). Up fractal = high[c] strictly > the 2 highs each side (resistance);
// down fractal = low[c] < the 2 lows each side (support). Confirmed 2 bars after center. Then ENTER on the candle
// that breaks the most-recent unbroken fractal: break ABOVE up-fractal -> HIGHER, break BELOW down-fractal -> LOWER.
// Two break definitions: CLOSE (close beyond level) and WICK (high/low pierces level). Entry close[j] -> settle close[j+1].
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7);
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cur[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cur[id].set(c.from,{h:c.max,l:c.min,c:c.close}); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of IDS) c[id]=new Map(); cur=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='fr'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);

  function scan(win, mode){ // mode='close' or 'wick'. returns {W,L} over all assets
    let W=0,L=0;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
      let upLvl=null,upAct=false,dnLvl=null,dnAct=false;
      for(let j=4;j<arr.length-1;j++){
        const c=j-2;  // confirm fractal centered at c using neighbors c-2..c+2 (c+2=j available now)
        if(c>=2){ const H=arr.map(x=>x.h),Lo=arr.map(x=>x.l);
          if(H[c]>H[c-1]&&H[c]>H[c-2]&&H[c]>H[c+1]&&H[c]>H[c+2]){ upLvl=H[c]; upAct=true; }
          if(Lo[c]<Lo[c-1]&&Lo[c]<Lo[c-2]&&Lo[c]<Lo[c+1]&&Lo[c]<Lo[c+2]){ dnLvl=Lo[c]; dnAct=true; }
        }
        if(arr[j+1].from-arr[j].from!==60) continue;
        const e=arr[j].c, n=arr[j+1].c; if(n===e) continue;
        const upBreak = upAct && (mode==='close' ? arr[j].c>upLvl : arr[j].h>upLvl);
        const dnBreak = dnAct && (mode==='close' ? arr[j].c<dnLvl : arr[j].l<dnLvl);
        if(upBreak){ const won=(n>e); if(won)W++;else L++; upAct=false; }
        else if(dnBreak){ const won=(n<e); if(won)W++;else L++; dnAct=false; }
      }
    }
    return {W,L};
  }
  console.log(`\n=== FRACTAL BREAKOUT · W1 now / W2 ${OOS_OFFSET}d · breakeven 53.5% ===\n`);
  console.log('break type | W1 win rate (trades) | W2 win rate (trades) | clears BE?');
  console.log('-----------|----------------------|----------------------|----------');
  for(const mode of ['close','wick']){ const a=wr(...Object.values(scan(W1,mode))), b=wr(...Object.values(scan(W2,mode)));
    const same=Math.sign(a.pct-50)===Math.sign(b.pct-50); const e1=Math.max(a.pct,100-a.pct),e2=Math.max(b.pct,100-b.pct);
    const clears=same&&e1-a.ci>53.5&&e2-b.ci>53.5;
    console.log(`${mode.padEnd(10)} | ${(a.pct.toFixed(1)+'% ('+a.N+')').padEnd(20)} | ${(b.pct.toFixed(1)+'% ('+b.N+')').padEnd(20)} | ${clears?'✅ YES':''}`);
  }
  console.log(`\n(win rate vs 53.5% breakeven · ✅ = clears it in BOTH windows after CI; <50% means fade the breakout)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
