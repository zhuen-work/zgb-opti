// Trend Catcher backtest — validate the new STRATEGY=trend-catcher against the current PB-live (10x20) baseline.
// Mirrors evalAssetTrend exactly: full stack m10<m20<m60 + WIDE separation on both pairs + price in trend body
//   + trend-COLOUR continuation candle + body filter + momentum break (close beyond prior close) + PSAR + MACD.
// Reports:
//   (A) RAW per-signal hit-rate (unbiased WR + N + CI) — Trend Catcher vs PB-live. THE headline.
//   (B) RUN-LENGTH distribution — how many consecutive candles qualify (is "capture 2-3 reds" real?).
//   (C) Multi-window L5 sim with faithful every-other-candle settlement gap (wipe-rate, median end).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const PAYOUT = { 1857:0.89,1971:0.89,1978:0.88,2270:0.88,2431:0.87,2432:0.87,2434:0.88,2435:0.87,2436:0.87,2048:0.87 };
const BLOCKS = Number(process.env.BLOCKS || 12);
const OFFSET_DAYS = Number(process.env.OFFSET_DAYS || 0);
const WIN_MIN = Number(process.env.WIN_MIN || 300);
const STEP_MIN = Number(process.env.STEP_MIN || 60);
const SETTLE_GAP = Number(process.env.SETTLE_GAP || 120); // faithful: 1-min option settles at N+1, next entry at N+2 → 120s
// Trend Catcher knobs (defaults match autotrader.js)
const TREND_SEP = Number(process.env.TREND_SEP_PCT || 0.0005);
const REQUIRE_BREAK = process.env.TREND_REQUIRE_BREAK !== '0';
const MIN_BODY = Number(process.env.TREND_MIN_BODY || 0.40);
// PB baseline knob
const PB_SEP = 0.0003;

const sma = (a,n) => a.length<n ? null : a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
const macdHist = (closes) => { if (closes.length<35) return null; const e12=ema(closes,12),e26=ema(closes,26); const macdLine=closes.map((_,i)=>e12[i]-e26[i]); const signal=ema(macdLine,9); const i=closes.length-1; return macdLine[i]-signal[i]; };
const parabolicSAR = (highs, lows, AFstart=0.02, AFstep=0.02, AFmax=0.20) => {
  const n=highs.length; if (n<2) return {sar:[]};
  const sar=new Array(n); let ep,af,t; sar[0]=lows[0];ep=highs[0];af=AFstart;t='UP';
  for (let i=1;i<n;i++){ let ns=sar[i-1]+af*(ep-sar[i-1]);
    if (t==='UP'){ ns=Math.min(ns,lows[i-1],i>=2?lows[i-2]:lows[i-1]); if (lows[i]<ns){t='DOWN';sar[i]=ep;ep=lows[i];af=AFstart;} else {sar[i]=ns; if(highs[i]>ep){ep=highs[i];af=Math.min(af+AFstep,AFmax);}} }
    else { ns=Math.max(ns,highs[i-1],i>=2?highs[i-2]:highs[i-1]); if (highs[i]>ns){t='UP';sar[i]=ep;ep=highs[i];af=AFstart;} else {sar[i]=ns; if(lows[i]<ep){ep=lows[i];af=Math.min(af+AFstep,AFmax);}} } }
  return {sar};
};

// ── Trend Catcher candidate (mirrors evalAssetTrend) ───────────────────────────────────────
function trendCandidate(arr, i) {
  if (i < 60 || i+1 >= arr.length) return null;
  const ci = arr.slice(0, i+1).map(c=>c.c);
  const m10=sma(ci,10), m20=sma(ci,20), m60=sma(ci,60);
  if (m10==null||m20==null||m60==null) return null;
  const c=arr[i].c, o=arr[i].o, hi=arr[i].h, lo=arr[i].l;
  const sepDown=(m20-m10)/m20>TREND_SEP && (m60-m20)/m60>TREND_SEP;
  const sepUp  =(m10-m20)/m20>TREND_SEP && (m20-m60)/m60>TREND_SEP;
  const trendDown = m10<m20 && m20<m60 && sepDown && c<m10;
  const trendUp   = m10>m20 && m20>m60 && sepUp   && c>m10;
  let entry=null;
  if (trendDown) entry='LOWER'; else if (trendUp) entry='HIGHER';
  if (!entry) return null;
  const sigGreen=c>o, sigRed=c<o;                                   // continuation colour
  if (!(entry==='HIGHER'?sigGreen:sigRed)) return null;
  if (MIN_BODY>0){ const range=hi-lo, body=Math.abs(c-o); if (range>0 && body/range<MIN_BODY) return null; }
  if (REQUIRE_BREAK){ const pc=arr[i-1].c; if (!(entry==='LOWER'?c<pc:c>pc)) return null; }
  const H=arr.slice(0,i).map(x=>x.h), L=arr.slice(0,i).map(x=>x.l);  // PSAR on closed bars
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(entry==='HIGHER'?c>sl:c<sl)) return null; }
  const hist=macdHist(ci); if (hist!=null && !(entry==='HIGHER'?hist>0:hist<0)) return null;
  return { dir: entry };
}

// ── PB-live candidate (current 10x20: stack+sep+MA60 gate + MA10/9 touch + UNION combo + PSAR + MACD) ──
function pbCandidate(arr, i) {
  if (i < 60 || i+1 >= arr.length) return null;
  const ci = arr.slice(0, i+1).map(c=>c.c);
  const m9=sma(ci,9), m10=sma(ci,10), m20=sma(ci,20), m60=sma(ci,60);
  if (m9==null||m10==null||m20==null||m60==null) return null;
  const c=arr[i].c, o=arr[i].o, hi=arr[i].h, lo=arr[i].l;
  const sepDown=(m20-m10)/m20>PB_SEP, sepUp=(m10-m20)/m20>PB_SEP;
  const stackDown = m10<m20 && sepDown && m20<m60, stackUp = m10>m20 && sepUp && m20>m60;
  let entry=null;
  if (stackDown){ if(c<m10&&hi>=m10)entry='LOWER'; else if(c<m9&&hi>=m9)entry='LOWER'; }
  else if (stackUp){ if(c>m10&&lo<=m10)entry='HIGHER'; else if(c>m9&&lo<=m9)entry='HIGHER'; }
  if (!entry) return null;
  const col = k => arr[k].c>arr[k].o ? 'G' : (arr[k].c<arr[k].o ? 'R' : '-');
  const sig=col(i), prev=col(i-1), prevPrev=col(i-2);              // UNION combo
  const sigOK = entry==='HIGHER' ? sig==='R' : sig==='G';
  const prevOK = entry==='HIGHER' ? prev==='G' : prev==='R';
  const ppOK = prevPrev==='G' || prevPrev==='R';
  if (!(sigOK && prevOK && ppOK)) return null;
  const H=arr.slice(0,i).map(x=>x.h), L=arr.slice(0,i).map(x=>x.l);
  if (H.length>=30){ const {sar}=parabolicSAR(H,L); const sl=sar[sar.length-1]; if (!(entry==='HIGHER'?c>sl:c<sl)) return null; }
  const hist=macdHist(ci); if (hist!=null && !(entry==='HIGHER'?hist>0:hist<0)) return null;
  return { dir: entry };
}

const UNIT=0.064, TIER=2.5, MULT=2.15, MAXLOSS=5, MAXWINS=5, DIR_LIMIT=3;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const baseStake=bal=>roundCent(UNIT*Math.floor(bal/TIER));
function simulate(signals, startBal) {
  let bal=startBal, lossStreak=0, wins=0, stake=baseStake(bal), busyUntil=0, maxLS=0, W=0,L=0, taken=0, wiped=false;
  const dirLoss={HIGHER:0,LOWER:0};
  for (const s of signals) {
    if (s.from < busyUntil) continue;
    if (dirLoss[s.dir] >= DIR_LIMIT) continue;
    if (stake > bal) stake = floorCent(bal);
    if (stake <= 0) { wiped=true; break; }
    busyUntil = s.from + SETTLE_GAP; taken++;
    if (s.nextC === s.entryC) continue;
    const win = (s.dir==='HIGHER') === (s.nextC > s.entryC);
    if (win) { W++; bal += stake*(PAYOUT[s.id]||0.87); wins++; lossStreak=0; dirLoss.HIGHER=0; dirLoss.LOWER=0; stake=baseStake(bal); if (wins>=MAXWINS) wins=0; }
    else { L++; bal -= stake; lossStreak++; dirLoss[s.dir]++; if (lossStreak>maxLS) maxLS=lossStreak; stake = (lossStreak>=MAXLOSS-1) ? floorCent(bal) : roundCent(stake*MULT); if (lossStreak>=MAXLOSS) { wiped=true; break; } }
  }
  return { taken, W, L, wr:(W+L)?(W/(W+L)*100):null, maxLS, wiped, finalBal:roundCent(bal) };
}
const median = a => { if (!a.length) return 0; const s=[...a].sort((x,y)=>x-y); const m=Math.floor(s.length/2); return s.length%2?s[m]:(s[m-1]+s[m])/2; };
const mean = a => a.length ? a.reduce((x,y)=>x+y,0)/a.length : 0;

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
  for (let k=0;k<BLOCKS;k++){
    const toK = baseTo - k*36000;
    for (const id of Object.keys(ASSETS)) {
      const rid='tc'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,180));
    }
  }
  await new Promise(r=>setTimeout(r,6000));

  // Build signal lists + qualifying-candle index sets (for run-length) per asset.
  const STRATS = { trend: trendCandidate, pb: pbCandidate };
  const sigs = { trend: [], pb: [] };
  const runLens = [];   // Trend Catcher: lengths of consecutive-qualifying-candle runs
  let amin=Infinity, amax=-Infinity, totalCandles=0;
  for (const id of Object.keys(ASSETS)) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
    totalCandles += arr.length;
    const trendIdx=[];
    for (let i=60;i<arr.length-1;i++){
      amin=Math.min(amin,arr[i].from); amax=Math.max(amax,arr[i].from);
      for (const key of Object.keys(STRATS)) {
        const s=STRATS[key](arr,i); if (!s) continue;
        sigs[key].push({from:arr[i].from,id:Number(id),dir:s.dir,entryC:arr[i].c,nextC:arr[i+1].c});
        if (key==='trend') trendIdx.push(i);
      }
    }
    // run-length: group consecutive qualifying candle indices (gap==1 = adjacent candle)
    let run=0;
    for (let j=0;j<trendIdx.length;j++){
      if (j>0 && trendIdx[j]-trendIdx[j-1]===1) run++; else { if (run>0) runLens.push(run); run=1; }
    }
    if (run>0) runLens.push(run);
  }
  for (const key of Object.keys(sigs)) sigs[key].sort((a,b)=>a.from-b.from);
  const span=((amax-amin)/3600).toFixed(0);
  console.log(`\n=== TREND CATCHER BACKTEST ===`);
  console.log(`candles: ${totalCandles} across ${Object.keys(ASSETS).length} assets · span ~${span}h · ${new Date(amin*1000).toISOString().slice(0,16)} .. ${new Date(amax*1000).toISOString().slice(0,16)}`);
  console.log(`knobs: TREND_SEP=${TREND_SEP} REQUIRE_BREAK=${REQUIRE_BREAK} MIN_BODY=${MIN_BODY} · settle-gap=${SETTLE_GAP}s (every-${SETTLE_GAP/60===2?'other':SETTLE_GAP/60+'th'}-candle)\n`);

  // (A) RAW per-signal hit-rate
  console.log(`=== (A) RAW per-signal hit-rate (unbiased — every signal counted once, no martingale) ===\n`);
  console.log('strategy        | signals | W     | L     | ties | raw WR  | 95% CI       | vs 53.5% BE');
  console.log('----------------|---------|-------|-------|------|---------|--------------|------------');
  for (const key of Object.keys(sigs)) {
    let W=0,L=0,T=0;
    for (const s of sigs[key]) { if (s.nextC===s.entryC){T++;continue;} const win=(s.dir==='HIGHER')===(s.nextC>s.entryC); if(win)W++;else L++; }
    const N=W+L, wr=N?W/N*100:0, ci=N?1.96*Math.sqrt(0.25/N)*100:0;
    const lbl = key==='trend'?'Trend Catcher ':'PB-live 10x20 ';
    console.log(`${lbl.padEnd(15)} | ${String(W+L+T).padStart(7)} | ${String(W).padStart(5)} | ${String(L).padStart(5)} | ${String(T).padStart(4)} | ${(wr.toFixed(1)+'%').padStart(6)} | ±${ci.toFixed(1)}pts ${(wr-ci>53.5?'>BE':wr+ci<53.5?'<BE':'~BE').padStart(4)} | ${(wr-53.5>=0?'+':'')}${(wr-53.5).toFixed(1)}pts`);
  }

  // (B) RUN-LENGTH distribution (Trend Catcher) — how many consecutive candles qualify
  console.log(`\n=== (B) RUN-LENGTH — consecutive qualifying candles per trend (the "capture 2-3 reds" test) ===\n`);
  if (!runLens.length) { console.log('(no trend signals)'); }
  else {
    const dist={}; for (const r of runLens) dist[Math.min(r,6)]=(dist[Math.min(r,6)]||0)+1;
    const tot=runLens.length;
    console.log('run length (consecutive candles) | count | % of runs | est. entries taken (every-other)');
    console.log('---------------------------------|-------|-----------|----------------------------------');
    for (let r=1;r<=6;r++){ const cnt=dist[r]||0; if(!cnt&&r<6) continue; const lbl=r===6?'6+':String(r); const entries=Math.ceil(r/(SETTLE_GAP/60)); console.log(`${lbl.padStart(32)} | ${String(cnt).padStart(5)} | ${((cnt/tot*100).toFixed(0)+'%').padStart(9)} | ~${entries}`); }
    const ge2=runLens.filter(r=>r>=2).length, ge3=runLens.filter(r=>r>=3).length;
    console.log(`\nruns: ${tot} · mean length ${mean(runLens).toFixed(1)} candles · ≥2 candles: ${(ge2/tot*100).toFixed(0)}% · ≥3 candles: ${(ge3/tot*100).toFixed(0)}%`);
    console.log(`(at ${SETTLE_GAP/60}-candle cadence, a run of N candles yields ~ceil(N/${SETTLE_GAP/60}) entries — that's the multi-entry the strategy buys you)`);
  }

  // (C) Multi-window L5 sim, fresh $100
  console.log(`\n=== (C) MULTI-WINDOW L5 SIM — sliding ${WIN_MIN}min step ${STEP_MIN}min, fresh $100, settle-gap ${SETTLE_GAP}s ===\n`);
  const WL=WIN_MIN*60, ST=STEP_MIN*60;
  const agg={}; for (const key of Object.keys(sigs)) agg[key]={n:0,wipes:0,wrs:[],fins:[],trades:[]};
  for (let w=amin; w+WL<=amax; w+=ST) {
    for (const key of Object.keys(sigs)) {
      const seg = sigs[key].filter(s=>s.from>=w && s.from<w+WL);
      const r = simulate(seg, 100);
      const a=agg[key]; a.n++; if (r.wiped) a.wipes++; if (r.wr!=null) a.wrs.push(r.wr); a.fins.push(r.finalBal); a.trades.push(r.taken);
    }
  }
  console.log('strategy        | wipe-rate | mean WR | median $end | mean trades/window');
  console.log('----------------|-----------|---------|-------------|-------------------');
  for (const key of Object.keys(sigs)) { const a=agg[key]; const lbl=key==='trend'?'Trend Catcher ':'PB-live 10x20 ';
    console.log(`${lbl.padEnd(15)} | ${((a.wipes/a.n*100).toFixed(0)+'%').padStart(8)}  | ${(a.wrs.length?mean(a.wrs).toFixed(1)+'%':'n/a').padStart(6)} | ${('$'+median(a.fins).toFixed(2)).padStart(11)} | ${mean(a.trades).toFixed(1).padStart(17)}`);
  }
  console.log(`\n(${agg.trend.n} windows · breakeven WR ≈ 53.5% · payouts 87-89%)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
