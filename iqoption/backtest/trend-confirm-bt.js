// Trend Catcher — CONFIRMATION-DELAY sweep. Question: does entering LATER (after the trend is confirmed by K
// already-printed trend bars) raise the next-candle WR vs entering on the first continuation candle?
// For each base Trend Catcher signal at candle i, compute confirmDepth = how many consecutive PRIOR bars were
// already (aligned stack + trend colour). Then level K = require confirmDepth >= K. K=0 is the current strategy.
// Everything precomputed per asset (rolling SMA, causal PSAR, causal MACD) so the sweep is one fast pass.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const BLOCKS = Number(process.env.BLOCKS || 12);
const OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);
const TREND_SEP = Number(process.env.TREND_SEP_PCT || 0.0005);
const MIN_BODY = Number(process.env.TREND_MIN_BODY || 0.40);
const REQUIRE_BREAK = process.env.TREND_REQUIRE_BREAK !== '0';
const MAXK = Number(process.env.MAXK || 5);
const WIN_MIN = Number(process.env.WIN_MIN || 300), STEP_MIN = Number(process.env.STEP_MIN || 60), SETTLE_GAP = Number(process.env.SETTLE_GAP || 120);

const rollingSMA = (a,n) => { const o=new Array(a.length).fill(null); let s=0; for(let i=0;i<a.length;i++){ s+=a[i]; if(i>=n)s-=a[i-n]; if(i>=n-1)o[i]=s/n; } return o; };
const emaArr = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
function macdHistArr(closes){ const e12=emaArr(closes,12),e26=emaArr(closes,26); const ml=closes.map((_,i)=>e12[i]-e26[i]); const sg=emaArr(ml,9); return closes.map((_,i)=> closes.length<35 ? null : ml[i]-sg[i]); }
function psarArr(highs, lows, AFstart=0.02, AFstep=0.02, AFmax=0.20){
  const n=highs.length; const sar=new Array(n).fill(null); if(n<2) return sar;
  let ep,af,t; sar[0]=lows[0]; ep=highs[0]; af=AFstart; t='UP';
  for(let i=1;i<n;i++){ let ns=sar[i-1]+af*(ep-sar[i-1]);
    if(t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if(lows[i]<ns){t='DOWN';sar[i]=ep;ep=lows[i];af=AFstart;} else {sar[i]=ns; if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFstep,AFmax);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if(highs[i]>ns){t='UP';sar[i]=ep;ep=highs[i];af=AFstart;} else {sar[i]=ns; if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFstep,AFmax);}} } }
  return sar;
}
const UNIT=0.064, TIER=2.5, MULT=2.15, MAXLOSS=5, MAXWINS=5, DIR_LIMIT=3;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const baseStake=bal=>roundCent(UNIT*Math.floor(bal/TIER));
function simulate(signals, startBal){
  let bal=startBal, ls=0, wins=0, stake=baseStake(bal), busy=0, W=0,L=0, taken=0, wiped=false; const dl={HIGHER:0,LOWER:0};
  for(const s of signals){ if(s.from<busy)continue; if(dl[s.dir]>=DIR_LIMIT)continue; if(stake>bal)stake=floorCent(bal); if(stake<=0){wiped=true;break;}
    busy=s.from+SETTLE_GAP; taken++; if(s.nextC===s.entryC)continue;
    const win=(s.dir==='HIGHER')===(s.nextC>s.entryC);
    if(win){ W++; bal+=stake*(PAYOUT[s.id]||0.87); wins++; ls=0; dl.HIGHER=0;dl.LOWER=0; stake=baseStake(bal); if(wins>=MAXWINS)wins=0; }
    else { L++; bal-=stake; ls++; dl[s.dir]++; stake=(ls>=MAXLOSS-1)?floorCent(bal):roundCent(stake*MULT); if(ls>=MAXLOSS){wiped=true;break;} } }
  return { taken, W, L, wiped, finalBal:roundCent(bal) };
}
const median=a=>{ if(!a.length)return 0; const s=[...a].sort((x,y)=>x-y); const m=Math.floor(s.length/2); return s.length%2?s[m]:(s[m-1]+s[m])/2; };
const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:0;

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const cand = {}; for (const id in ASSETS) cand[id] = new Map();
  const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name==='candles' && p.msg && Array.isArray(p.msg.candles)) {
      const id = reqMap[p.request_id]; if (!id || !cand[id]) return;
      for (const c of p.msg.candles) if (c.to-c.from===60) cand[id].set(c.from, {o:c.open,h:c.max,l:c.min,c:c.close});
    }
  });
  await page.evaluate(() => { if (!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);} ; window.__btHooked=true; } }).catch(()=>{});
  for (let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if (ok) break; await new Promise(r=>setTimeout(r,1000)); }
  const nowSec = Math.floor(Date.now()/1000); const baseTo = nowSec - OFFSET_DAYS*86400; let rn=0;
  for (let k=0;k<BLOCKS;k++){ const toK = baseTo - k*36000;
    for (const id of Object.keys(ASSETS)) { const rid='cf'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,6000));

  // signals[K] accumulates entries whose confirmDepth >= K, tagged with outcome timing for sim.
  const byK = {}; for (let K=0;K<=MAXK;K++) byK[K]=[];
  let amin=Infinity, amax=-Infinity, totalCandles=0;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    totalCandles += arr.length; if (arr.length<70) continue;
    const cl=arr.map(c=>c.c), hi=arr.map(c=>c.h), lo=arr.map(c=>c.l);
    const m10=rollingSMA(cl,10), m20=rollingSMA(cl,20), m60=rollingSMA(cl,60);
    const hist=macdHistArr(cl), sar=psarArr(hi,lo);
    const col=arr.map(c=> c.c<c.o?'R':(c.c>c.o?'G':'-'));
    // aligned-trend bar (for confirmation count): stack aligned in dir AND trend colour
    const alignedDir=(j)=>{ if(m10[j]==null||m60[j]==null) return null; if(m10[j]<m20[j]&&m20[j]<m60[j]&&col[j]==='R') return 'LOWER'; if(m10[j]>m20[j]&&m20[j]>m60[j]&&col[j]==='G') return 'HIGHER'; return null; };
    for (let i=60;i<arr.length-1;i++){
      if(m10[i]==null||m20[i]==null||m60[i]==null) continue;
      const c=arr[i].c,o=arr[i].o;
      const sepDown=(m20[i]-m10[i])/m20[i]>TREND_SEP && (m60[i]-m20[i])/m60[i]>TREND_SEP;
      const sepUp  =(m10[i]-m20[i])/m20[i]>TREND_SEP && (m20[i]-m60[i])/m60[i]>TREND_SEP;
      const trendDown=m10[i]<m20[i]&&m20[i]<m60[i]&&sepDown&&c<m10[i];
      const trendUp  =m10[i]>m20[i]&&m20[i]>m60[i]&&sepUp&&c>m10[i];
      let dir=null; if(trendDown)dir='LOWER'; else if(trendUp)dir='HIGHER'; if(!dir) continue;
      if(!(dir==='LOWER'?col[i]==='R':col[i]==='G')) continue;                      // continuation colour
      if(MIN_BODY>0){ const rg=arr[i].h-arr[i].l, bd=Math.abs(c-o); if(rg>0&&bd/rg<MIN_BODY) continue; } // body
      if(REQUIRE_BREAK){ const pc=arr[i-1].c; if(!(dir==='LOWER'?c<pc:c>pc)) continue; }                // momentum
      if(sar[i-1]!=null && !(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1])) continue;        // PSAR (visible dot = i-1)
      if(hist[i]!=null && !(dir==='HIGHER'?hist[i]>0:hist[i]<0)) continue;           // MACD
      // confirmation depth: consecutive prior bars already aligned-trend in the SAME direction
      let depth=0; for(let j=i-1;j>=60;j--){ if(alignedDir(j)===dir) depth++; else break; }
      const sigRec={from:arr[i].from,id:Number(id),dir,entryC:c,nextC:arr[i+1].c};
      amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
      for(let K=0;K<=MAXK;K++) if(depth>=K) byK[K].push(sigRec);
    }
  }
  for(let K=0;K<=MAXK;K++) byK[K].sort((a,b)=>a.from-b.from);
  const span=((amax-amin)/3600).toFixed(0);
  console.log(`\n=== TREND CATCHER — CONFIRMATION-DELAY SWEEP ===`);
  console.log(`candles: ${totalCandles} · span ~${span}h · knobs SEP=${TREND_SEP} BODY=${MIN_BODY} BREAK=${REQUIRE_BREAK}`);
  console.log(`K = consecutive prior aligned-trend bars required before entry (K=0 = current Trend Catcher)\n`);

  // (A) raw WR per confirmation depth
  console.log('=== (A) RAW next-candle WR vs confirmation depth ===\n');
  console.log(' K | meaning                          | signals | W     | L     | raw WR  | 95% CI    | vs 53.5% BE');
  console.log('---|----------------------------------|---------|-------|-------|---------|-----------|------------');
  const MEAN={0:'enter on 1st continuation candle',1:'>=1 trend bar already printed',2:'>=2 trend bars printed',3:'>=3 trend bars printed',4:'>=4 trend bars printed',5:'>=5 trend bars printed'};
  for(let K=0;K<=MAXK;K++){ let W=0,L=0,T=0; for(const s of byK[K]){ if(s.nextC===s.entryC){T++;continue;} const win=(s.dir==='HIGHER')===(s.nextC>s.entryC); if(win)W++;else L++; }
    const N=W+L, wr=N?W/N*100:0, ci=N?1.96*Math.sqrt(0.25/N)*100:0;
    console.log(`${String(K).padStart(2)} | ${MEAN[K].padEnd(32)} | ${String(W+L+T).padStart(7)} | ${String(W).padStart(5)} | ${String(L).padStart(5)} | ${(wr.toFixed(1)+'%').padStart(6)} | ±${ci.toFixed(1)}pts | ${(wr-53.5>=0?'+':'')}${(wr-53.5).toFixed(1)}pts ${wr-ci>53.5?'✅':''}`); }

  // (B) L5 sim per depth (fresh $100 sliding windows)
  console.log(`\n=== (B) L5 SIM per depth — sliding ${WIN_MIN}min/${STEP_MIN}min, fresh $100, settle-gap ${SETTLE_GAP}s ===\n`);
  console.log(' K | wipe-rate | median $end | mean trades/window');
  console.log('---|-----------|-------------|-------------------');
  const WL=WIN_MIN*60, ST=STEP_MIN*60;
  for(let K=0;K<=MAXK;K++){ let n=0,wipes=0; const fins=[],trd=[];
    for(let w=amin; w+WL<=amax; w+=ST){ const seg=byK[K].filter(s=>s.from>=w&&s.from<w+WL); const r=simulate(seg,100); n++; if(r.wiped)wipes++; fins.push(r.finalBal); trd.push(r.taken); }
    console.log(`${String(K).padStart(2)} | ${((wipes/n*100).toFixed(0)+'%').padStart(8)}  | ${('$'+median(fins).toFixed(2)).padStart(11)} | ${mean(trd).toFixed(1).padStart(17)}`); }
  console.log(`\n(breakeven WR ≈ 53.5% · ✅ = CI lower bound clears breakeven)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
