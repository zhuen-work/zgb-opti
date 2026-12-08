// REGIME-INVERT BACKTEST — 2026-07-09 (user goal: "if the regime is inverted, use the guard as part of ML to
// know it and INVERT the signal entry; when it's no longer inverted, follow again").
//
// The stream guard already tracks a rolling FOLLOW-direction win-rate (the self-label stream). Today it SUSPENDS
// when that WR drops (regime inverted). The ask: instead of suspending, FADE the run while inverted, revert to
// following when it normalises.
//
// This only works if "inversion" PERSISTS — i.e. a weak recent follow-stream predicts the NEXT follow-signal also
// loses (so fading it wins). If loss streaks are iid (this week's quant finding), the rolling WR is just noise and
// conditioning direction on it chases variance: you flip right after a bad run (which mean-reverts) and flip back
// right after a good one — buy-high-sell-low. So the core test is the conditional persistence, THEN the policy WR.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:1,2451:1,2443:1,2415:1,2448:1,2265:1,1975:1,2149:1,2313:1,2319:1};

// ---- rebuild RF signals (3-run fresh, follow-win label) — same construction as rf-ml-overfit-check ----
const sigs = [];
for (const idS of Object.keys(bars)) {
  if (!NAMES[idS]) continue;
  const raw = bars[idS]; const b10 = new Map(); for (const b of raw) b10.set(b[0], b);
  const t0 = Math.ceil(raw[0][0]/60)*60, t1 = Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M = [];
  for (let t = t0; t <= t1; t += 60) { const f = b10.get(t), l = b10.get(t+50); if (!f||!l) continue;
    M.push({t,o:f[1],c:l[4]}); }
  for (let i=3;i<M.length-1;i++){
    if (M[i+1].t!==M[i].t+60) continue;
    let col=null,run=0;
    for(let k=i;k>=0;k--){const c=Math.sign(M[k].c-M[k].o); if(!c)break; if(col==null)col=c; if(c!==col)break; run++;}
    if(run!==3) continue;                                  // fresh 3-run only
    // fresh-only: candle before the run must not be same colour
    const i0=i-run; if(i0>=0 && M[i0+1].t-M[i0].t===60){const c0=Math.sign(M[i0].c-M[i0].o); if(c0===col) continue;}
    const e=M[i+1]; if(e.c===e.o) continue;                // entry candle tie → drop
    const followWin=(col>0?e.c>e.o:e.c<e.o)?1:0;
    sigs.push({t:e.t, day:Math.floor(e.t/86400), win:followWin});
  }
}
sigs.sort((a,b)=>a.t-b.t);
const N = sigs.length;
const mean = a => a.reduce((s,x)=>s+x,0)/a.length;
const pct = x => (100*x).toFixed(2)+'%';
const BE_87 = 100/187, BE_88 = 100/188;  // blitz breakeven at 87 / 88% payout

console.log(`\n=== RF signal stream: ${N} signals, ${new Set(sigs.map(s=>s.day)).size} days ===`);
console.log(`baseline FOLLOW win-rate: ${pct(mean(sigs.map(s=>s.win)))}  (breakeven @87%=${pct(BE_87)}, @88%=${pct(BE_88)})`);

// ---- TEST 1: persistence — does a weak rolling stream predict the next follow-signal? ----
// rolling WR over the previous W signals (STRICT, excludes current → no lookahead), bucket the next outcome.
function persistence(W){
  const buckets = { inv:[], mid:[], hot:[] };
  for (let i=W;i<N;i++){
    const wr = mean(sigs.slice(i-W,i).map(s=>s.win));
    const b = wr<0.40 ? 'inv' : wr>=0.48 ? 'hot' : 'mid';
    buckets[b].push(sigs[i].win);
  }
  const fmt = a => a.length? `${pct(mean(a))} (n=${a.length})` : 'n=0';
  console.log(`  W=${W}:  after-weak(<40%) next-follow=${fmt(buckets.inv)}  |  mid=${fmt(buckets.mid)}  |  after-hot(>=48%) next-follow=${fmt(buckets.hot)}`);
  return buckets;
}
console.log(`\n=== TEST 1: persistence (if regime is real, after-weak next-follow WR should be <50% → fade wins) ===`);
[12,20,30,40].forEach(persistence);

// ---- TEST 2: policy simulation (hysteresis: follow⇄fade), prequential, over a grid ----
// mode starts 'follow'. flip to 'fade' when rolling swr < INV; back to 'follow' when swr >= REV.
// actual bet outcome: follow→win; fade→1-win. Compare vs always-follow and vs suspend-when-inverted.
function simulate(W, INV, REV){
  let mode='follow';
  const outFollow=[], outInvert=[], takenSuspend=[]; // per-signal actual outcomes for each policy
  const perDayInv={}, perDayFol={};
  for (let i=0;i<N;i++){
    // decide using labels strictly before i (available at decision time)
    if (i>=W){
      const swr = mean(sigs.slice(i-W,i).map(s=>s.win));
      if (mode==='follow' && swr<INV) mode='fade';
      else if (mode==='fade' && swr>=REV) mode='follow';
    }
    const w = sigs[i].win;
    const invOut = mode==='fade' ? 1-w : w;   // INVERT policy
    outInvert.push(invOut);
    outFollow.push(w);                         // baseline follow
    if (!(mode==='fade')) takenSuspend.push(w);// SUSPEND policy trades only in follow mode (skips inverted)
    (perDayInv[sigs[i].day]=perDayInv[sigs[i].day]||[]).push(invOut);
    (perDayFol[sigs[i].day]=perDayFol[sigs[i].day]||[]).push(w);
  }
  // per-day: how many days does INVERT beat FOLLOW?
  let daysBetter=0, daysWorse=0, dayDeltas=[];
  for (const d in perDayInv){ const di=mean(perDayInv[d]), df=mean(perDayFol[d]); dayDeltas.push(di-df); if(di>df)daysBetter++; else if(di<df)daysWorse++; }
  const fadeShare = outInvert.length? mean(sigs.map((s,i)=>0)) : 0; // placeholder
  return {
    invWR: mean(outInvert), folWR: mean(outFollow),
    suspWR: takenSuspend.length?mean(takenSuspend):null, suspN: takenSuspend.length,
    daysBetter, daysWorse, nDays:Object.keys(perDayInv).length,
    dayDeltaMean: mean(dayDeltas),
  };
}

console.log(`\n=== TEST 2: INVERT policy vs FOLLOW baseline (hysteresis grid) ===`);
console.log(`W    INV    REV  | INVERT-WR   FOLLOW-WR   Δ      | days INVERT>FOLLOW  | SUSPEND-WR(taken)`);
const grid=[];
for (const W of [12,20,30]) for (const INV of [0.35,0.40,0.44]) for (const REV of [0.48,0.52]){
  if (REV<=INV) continue;
  const r=simulate(W,INV,REV);
  grid.push({W,INV,REV,...r});
  console.log(`${W}   ${INV.toFixed(2)}  ${REV.toFixed(2)} |  ${pct(r.invWR)}    ${pct(r.folWR)}   ${(100*(r.invWR-r.folWR)>=0?'+':'')}${(100*(r.invWR-r.folWR)).toFixed(2)}pp | ${r.daysBetter}/${r.nDays} (${r.daysWorse} worse) | ${r.suspWR!=null?pct(r.suspWR)+' (n='+r.suspN+')':'-'}`);
}

// ---- TEST 3: IS/OOS split (first 60% tune, last 40% validate) on the best-by-IS config ----
console.log(`\n=== TEST 3: IS/OOS split of the best-IS config ===`);
const cut=Math.floor(N*0.6);
function simRange(lo,hi,W,INV,REV){
  let mode='follow'; const out=[];
  for(let i=0;i<N;i++){
    if(i>=W){const swr=mean(sigs.slice(i-W,i).map(s=>s.win)); if(mode==='follow'&&swr<INV)mode='fade'; else if(mode==='fade'&&swr>=REV)mode='follow';}
    if(i>=lo&&i<hi){const w=sigs[i].win; out.push(mode==='fade'?1-w:w);}
  }
  return {wr:mean(out),n:out.length};
}
// pick best config by IS invert-WR
let best=null;
for (const g of grid){ const is=simRange(0,cut,g.W,g.INV,g.REV); if(!best||is.wr>best.is.wr) best={g,is}; }
const oos=simRange(cut,N,best.g.W,best.g.INV,best.g.REV);
const isFol=simRange(0,cut,999999,0,1), oosFol=simRange(cut,N,999999,0,1); // W huge → never flips = pure follow
console.log(`best-IS config: W=${best.g.W} INV=${best.g.INV} REV=${best.g.REV}`);
console.log(`  IS  invert=${pct(best.is.wr)} (n=${best.is.n})  follow=${pct(isFol.wr)}   Δ=${(100*(best.is.wr-isFol.wr)).toFixed(2)}pp`);
console.log(`  OOS invert=${pct(oos.wr)} (n=${oos.n})  follow=${pct(oosFol.wr)}   Δ=${(100*(oos.wr-oosFol.wr)).toFixed(2)}pp`);
console.log(`  breakeven @87% = ${pct(BE_87)}\n`);
