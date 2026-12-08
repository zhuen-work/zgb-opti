// PSAR Break + 1-candle colour filter. Per user 2026-06-10: after a bearish break, enter LOWER on either
//   (A=fade) a GREEN candle, or (B=momentum) a RED candle. Mirror for HIGHER. Tests both definitions of "break":
//   FLIP   = PSAR flipped on THIS candle (trend[i]!=trend[i-1])
//   REGIME = PSAR is currently in the trend direction (trend[i]==DOWN/UP), any candle after the flip
// Entry near close of bar i → settles close[i+1]. Reference: plain PSAR break (no colour) was ~50-51% both windows.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const BLOCKS = Number(process.env.BLOCKS || 12), OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);
const WIN_MIN = Number(process.env.WIN_MIN || 300), STEP_MIN = Number(process.env.STEP_MIN || 60), SETTLE_GAP = Number(process.env.SETTLE_GAP || 120);
function psarFull(highs, lows, AFs=0.02, AFp=0.02, AFm=0.20){
  const n=highs.length; const sar=new Array(n).fill(null), trend=new Array(n).fill(null); if(n<2) return {sar,trend};
  let ep,af,t; sar[0]=lows[0]; ep=highs[0]; af=AFs; t='UP'; trend[0]='UP';
  for(let i=1;i<n;i++){ let ns=sar[i-1]+af*(ep-sar[i-1]);
    if(t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if(lows[i]<ns){t='DOWN';sar[i]=ep;ep=lows[i];af=AFs;}else{sar[i]=ns;if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFp,AFm);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if(highs[i]>ns){t='UP';sar[i]=ep;ep=highs[i];af=AFs;}else{sar[i]=ns;if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFp,AFm);}} }
    trend[i]=t; }
  return {sar,trend};
}
const UNIT=0.064, TIER=2.5, MULT=2.15, MAXLOSS=5, MAXWINS=5, DIR_LIMIT=3;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100, baseStake=bal=>roundCent(UNIT*Math.floor(bal/TIER));
function simulate(signals, startBal){
  let bal=startBal, ls=0, wins=0, stake=baseStake(bal), busy=0, W=0,L=0,taken=0,wiped=false; const dl={HIGHER:0,LOWER:0};
  for(const s of signals){ if(s.from<busy)continue; if(dl[s.dir]>=DIR_LIMIT)continue; if(stake>bal)stake=floorCent(bal); if(stake<=0){wiped=true;break;}
    busy=s.from+SETTLE_GAP; taken++; if(s.nextC===s.entryC)continue;
    const win=(s.dir==='HIGHER')===(s.nextC>s.entryC);
    if(win){ W++; bal+=stake*(PAYOUT[s.id]||0.87); wins++; ls=0; dl.HIGHER=0;dl.LOWER=0; stake=baseStake(bal); if(wins>=MAXWINS)wins=0; }
    else { L++; bal-=stake; ls++; dl[s.dir]++; stake=(ls>=MAXLOSS-1)?floorCent(bal):roundCent(stake*MULT); if(ls>=MAXLOSS){wiped=true;break;} } }
  return {taken,W,L,wiped,finalBal:roundCent(bal)};
}
const median=a=>{ if(!a.length)return 0; const s=[...a].sort((x,y)=>x-y); const m=Math.floor(s.length/2); return s.length%2?s[m]:(s[m-1]+s[m])/2; };
const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:0;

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
  for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of Object.keys(ASSETS)){ const rid='pc'+id+'-'+(++rn); reqMap[rid]=Number(id);
    await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,6000));

  // variant key -> signal list. dir mapping: DOWN-context => LOWER, UP-context => HIGHER.
  const V = ['flip_fade','flip_mom','regime_fade','regime_mom'];
  const sigs = {}; for(const v of V) sigs[v]=[];
  let amin=Infinity, amax=-Infinity;
  for(const id of Object.keys(ASSETS)){
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<70) continue;
    const hi=arr.map(c=>c.h), lo=arr.map(c=>c.l); const {trend}=psarFull(hi,lo);
    for(let i=60;i<arr.length-1;i++){
      if(trend[i]==null||trend[i-1]==null) continue;
      const down = trend[i]==='DOWN', up = trend[i]==='UP';
      const flip = trend[i]!==trend[i-1];
      const green = arr[i].c>arr[i].o, red = arr[i].c<arr[i].o;
      const dir = down ? 'LOWER' : 'HIGHER';
      // fade = candle colour OPPOSITE the trend (down→green / up→red); mom = candle colour WITH trend (down→red / up→green)
      const fadeColour = down ? green : red;
      const momColour  = down ? red   : green;
      const rec={from:arr[i].from,id:Number(id),dir,entryC:arr[i].c,nextC:arr[i+1].c};
      let any=false;
      if(flip && fadeColour){ sigs.flip_fade.push(rec); any=true; }
      if(flip && momColour ){ sigs.flip_mom.push(rec);  any=true; }
      if(fadeColour){ sigs.regime_fade.push(rec); any=true; }
      if(momColour ){ sigs.regime_mom.push(rec);  any=true; }
      if(any){ amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from); }
    }
  }
  for(const v of V) sigs[v].sort((a,b)=>a.from-b.from);
  console.log(`\n=== PSAR BREAK + CANDLE-COLOUR FILTER ${OFFSET_DAYS?`(OOS, ${OFFSET_DAYS}d)`:'(in-sample)'} ===`);
  console.log(`span ~${((amax-amin)/3600).toFixed(0)}h · breakeven 53.5%\n`);
  const NAME = { flip_fade:'FLIP + fade (green→lower)', flip_mom:'FLIP + mom (red→lower)', regime_fade:'REGIME + fade (green→lower)', regime_mom:'REGIME + mom (red→lower)' };
  console.log('=== (A) RAW per-signal WR ===\n');
  console.log('variant                      | signals | W     | L     | raw WR  | 95% CI    | vs BE');
  console.log('-----------------------------|---------|-------|-------|---------|-----------|------');
  for(const v of V){ let W=0,L=0,T=0; for(const s of sigs[v]){ if(s.nextC===s.entryC){T++;continue;} const win=(s.dir==='HIGHER')===(s.nextC>s.entryC); if(win)W++;else L++; }
    const N=W+L, wr=N?W/N*100:0, ci=N?1.96*Math.sqrt(0.25/N)*100:0;
    console.log(`${NAME[v].padEnd(28)} | ${String(W+L+T).padStart(7)} | ${String(W).padStart(5)} | ${String(L).padStart(5)} | ${(wr.toFixed(1)+'%').padStart(6)} | ±${ci.toFixed(1)}pts | ${(wr-53.5>=0?'+':'')}${(wr-53.5).toFixed(1)} ${wr-ci>53.5?'✅':''}`); }
  console.log(`\n=== (B) L5 SIM — sliding ${WIN_MIN}/${STEP_MIN}min fresh $100 ===\n`);
  console.log('variant                      | wipe-rate | median $end | trades/win');
  console.log('-----------------------------|-----------|-------------|-----------');
  const WL=WIN_MIN*60, ST=STEP_MIN*60;
  for(const v of V){ let n=0,wipes=0; const fins=[],trd=[];
    for(let w=amin; w+WL<=amax; w+=ST){ const seg=sigs[v].filter(s=>s.from>=w&&s.from<w+WL); const r=simulate(seg,100); n++; if(r.wiped)wipes++; fins.push(r.finalBal); trd.push(r.taken); }
    console.log(`${NAME[v].padEnd(28)} | ${((wipes/n*100).toFixed(0)+'%').padStart(8)}  | ${('$'+median(fins).toFixed(2)).padStart(11)} | ${mean(trd).toFixed(1).padStart(9)}`); }
  console.log(`\n(✅ = CI lower bound clears breakeven)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
