// PLANTED-EDGE TEST — the strongest check of "could the backtest be silently destroying a real edge?"
// We GENERATE synthetic candle data with a KNOWN continuation probability p (P(next move = last move) = p),
// then run the SAME continuation-bet + the SAME close[i]->close[i+1] outcome logic used on real data.
// If the backtest recovers ~p for each planted p, the pipeline transmits real edges faithfully -> the ~50%
// on REAL data is genuine (no hidden edge being washed out). No CDP needed; this is pure synthetic.
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };

// Build a synthetic close series of length n with planted continuation prob p, then bet continuation through
// the EXACT same outcome rule as the live backtests (won iff (dir==HIGHER)==(close[i+1]>close[i])).
function recover(p, n){
  let prevD = Math.random()<0.5?1:-1;
  let price = 100;
  const closes=[price];
  for(let i=1;i<n;i++){
    const d = Math.random()<p ? prevD : -prevD;        // continue w.p. p, else flip
    const step = 0.01*(0.5+Math.random());             // random magnitude (independent of direction)
    price = +(price + d*step).toFixed(5);
    closes.push(price); prevD = d;
  }
  // strategy: dir = direction of the just-closed move; bet it continues. outcome = close[i]->close[i+1].
  let W=0,L=0;
  for(let i=1;i<closes.length-1;i++){
    if(closes[i]===closes[i-1]) continue;
    const dir = closes[i]>closes[i-1] ? 'HIGHER':'LOWER';
    const e=closes[i], nx=closes[i+1]; if(nx===e) continue;
    const won = (dir==='HIGHER')===(nx>e);             // SAME outcome logic as every real backtest
    if(won)W++;else L++;
  }
  return wr(W,L);
}

console.log(`\n=== PLANTED-EDGE RECOVERY TEST (synthetic data, real outcome logic) ===\n`);
console.log('planted continuation p | recovered win rate (trades) | matches plant?');
console.log('-----------------------|-----------------------------|---------------');
for(const p of [0.40,0.45,0.50,0.55,0.60,0.65]){
  const r=recover(p, 200000);
  const planted=(p*100).toFixed(0)+'%';
  const match = Math.abs(r.pct - p*100) < 1.0 ? 'YES (±'+Math.abs(r.pct-p*100).toFixed(2)+')' : 'NO ('+(r.pct-p*100).toFixed(2)+' off)';
  console.log(`${planted.padStart(22)} | ${(r.pct.toFixed(2)+'% ('+r.N+')').padEnd(27)} | ${match}`);
}
console.log(`\nIf recovered ≈ planted for every row, the backtest pipeline faithfully transmits ANY real edge.`);
console.log(`=> The ~50% on REAL data is therefore a real property of the market, not the method washing edges out.`);
