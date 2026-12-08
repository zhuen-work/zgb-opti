// TIME-OF-DAY scan. Does next-candle predictability vary by hour? Two dense base bets over ALL candles:
//   CONT  = bet the current candle's direction continues (momentum)  -> win if next candle same dir
//   UPDRIFT = always bet HIGHER                                       -> win if next candle up (directional drift)
// Bucketed by UTC hour, two independent windows (now / OOS_OFFSET back). Dense => ~3k trades/hour => ±1.8pt power.
// A tradeable hour effect must deviate from 50% by > ~3.5pt CONSISTENTLY in both windows.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||10);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let curCand=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!curCand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) curCand[id].set(c.from,{o:c.open,c:c.close}); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of IDS) c[id]=new Map(); curCand=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='td'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);

  function byHour(cmAll){ // returns per-hour {contW,contL,upW,upL}
    const H=Array.from({length:24},()=>({cw:0,cl:0,uw:0,ul:0}));
    for(const id of IDS){ const arr=[...cmAll[id].entries()].sort((a,b)=>a[0]-b[0]);
      for(let i=1;i<arr.length-1;i++){ const [f,c]=arr[i]; const prev=arr[i-1][1], nxt=arr[i+1][1];
        if(arr[i+1][0]-f!==60) continue;                          // contiguous next only
        if(nxt.c===c.c) continue;
        const hr=Math.floor(f/3600)%24;
        const curUp=c.c>prev.c, nextUp=nxt.c>c.c;
        if(curUp===nextUp)H[hr].cw++;else H[hr].cl++;            // continuation
        if(nextUp)H[hr].uw++;else H[hr].ul++;                    // up-drift
      } }
    return H;
  }
  const H1=byHour(W1), H2=byHour(W2);
  const wr=(W,L)=>{ const N=W+L; return {N,wr:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
  console.log(`\n=== TIME-OF-DAY (UTC hour) · W1 now / W2 ${OOS_OFFSET}d back · breakeven 53.5% ===`);
  console.log(`\nhr | CONT W1 (n)      | CONT W2          | UPDRIFT W1       | UPDRIFT W2       | flag`);
  console.log(`---|------------------|------------------|------------------|------------------|-----`);
  let best=null;
  for(let h=0;h<24;h++){ const c1=wr(H1[h].cw,H1[h].cl),c2=wr(H2[h].cw,H2[h].cl),u1=wr(H1[h].uw,H1[h].ul),u2=wr(H2[h].uw,H2[h].ul);
    // tradeable: CONT or its inverse (reversion) clears BE both windows; same for updrift or its inverse (down-drift)
    const contEff1=Math.max(c1.wr,100-c1.wr), contEff2=Math.max(c2.wr,100-c2.wr), contSame=Math.sign(c1.wr-50)===Math.sign(c2.wr-50);
    const upEff1=Math.max(u1.wr,100-u1.wr), upEff2=Math.max(u2.wr,100-u2.wr), upSame=Math.sign(u1.wr-50)===Math.sign(u2.wr-50);
    const contHit = contSame && contEff1-c1.ci>53.5 && contEff2-c2.ci>53.5;
    const upHit   = upSame   && upEff1-u1.ci>53.5   && upEff2-u2.ci>53.5;
    const flag = (contHit?'C✅ ':'')+(upHit?'U✅':'');
    console.log(`${String(h).padStart(2)} | ${(c1.wr.toFixed(1)+'% ('+c1.N+')').padEnd(16)} | ${(c2.wr.toFixed(1)+'% ('+c2.N+')').padEnd(16)} | ${(u1.wr.toFixed(1)+'% ('+u1.N+')').padEnd(16)} | ${(u2.wr.toFixed(1)+'% ('+u2.N+')').padEnd(16)} | ${flag}`);
  }
  console.log(`\n(CONT = continuation hit-rate; UPDRIFT = P(next up). >50 and <50 both tradeable if consistent.)`);
  console.log(`(C✅/U✅ = that bet's effective WR clears 53.5% BE in BOTH windows — a real time-of-day edge)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
