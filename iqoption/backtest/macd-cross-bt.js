// MACD histogram ZERO-CROSS as the primary entry (per user 2026-06-10). Histogram = MACD line - signal line
// (= blue - orange). prev candle hist < 0 AND signal candle hist > 0  -> HIGHER (bullish cross). Mirror -> LOWER.
// No other gates. Entry at close[i] (in-progress candle where the cross prints) -> settles close[i+1]. today/IS/OOS.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OFFSET_DAYS=Number(process.env.OFFSET_DAYS||0);
const emaArr=(a,n)=>{ const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
const macdHistArr=(cl)=>{ const e12=emaArr(cl,12),e26=emaArr(cl,26); const ml=cl.map((_,i)=>e12[i]-e26[i]); const sg=emaArr(ml,9); return cl.map((_,i)=> cl.length<35?null:ml[i]-sg[i]); };
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand={}; for(const id of IDS) cand[id]=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cand[id].set(c.from,c.close); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0; const baseTo=Math.floor(Date.now()/1000)-OFFSET_DAYS*86400;
  for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='mc'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,160)); } }
  await new Promise(r=>setTimeout(r,6000));

  const sigs=[]; let amin=Infinity, amax=-Infinity;
  for(const id of IDS){ const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],c:e[1]}));
    const cl=arr.map(x=>x.c); const hist=macdHistArr(cl);
    for(let i=35;i<arr.length-1;i++){ if(hist[i]==null||hist[i-1]==null)continue; if(arr[i+1].from-arr[i].from!==60)continue;
      let dir=null; if(hist[i-1]<0&&hist[i]>0)dir='HIGHER'; else if(hist[i-1]>0&&hist[i]<0)dir='LOWER'; if(!dir)continue;
      sigs.push({from:arr[i].from,dir,entryC:arr[i].c,nextC:arr[i+1].c}); amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
    } }
  const mytShift=8*3600*1000, mt=new Date(Date.now()+mytShift); const todayStart=Math.floor((Date.UTC(mt.getUTCFullYear(),mt.getUTCMonth(),mt.getUTCDate())-mytShift)/1000);
  const won=s=>(s.dir==='HIGHER')===(s.nextC>s.entryC);
  const VIEWS = OFFSET_DAYS===0 ? [['TODAY',s=>s.from>=todayStart],['IN-SAMPLE',()=>true]] : [['OOS',()=>true]];
  console.log(`\n=== MACD HISTOGRAM ZERO-CROSS ${OFFSET_DAYS?`[OOS ${OFFSET_DAYS}d]`:''} · span ~${((amax-amin)/3600).toFixed(0)}h · breakeven 53.5% ===\n`);
  console.log('view       | trades | win rate | 95% CI    | vs breakeven');
  console.log('-----------|--------|----------|-----------|-------------');
  for(const [lab,f] of VIEWS){ let W=0,L=0; for(const s of sigs){ if(!f(s))continue; if(s.nextC===s.entryC)continue; if(won(s))W++;else L++; }
    const r=wr(W,L); console.log(`${lab.padEnd(10)} | ${String(r.N).padStart(6)} | ${(r.N?r.pct.toFixed(1)+'%':'n/a').padStart(8)} | ±${r.ci.toFixed(1)}%   | ${r.pct>=53.5?'ABOVE':'below'} (need 53.5%) ${r.N&&r.pct-r.ci>53.5?'✅':''}`); }
  console.log(`\n(win rate vs 53.5% breakeven · ✅ = CI lower bound clears breakeven)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
