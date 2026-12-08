// SEQUENCE COMPARE BACKTEST — 2026-07-10 (user: "run backfill and compare the seq and outcome").
// Reconstructs the RF signal stream from historical candles, then Monte-Carlos the L6 martingale under each
// flip-sequence (seq0/1/2/3) to see which — if any — reaches $200 more often / wipes less. Sequences differ ONLY
// in which loss-rungs invert the entry direction; a win resets the ladder to rung 0 (follow).
//   seq0 {}      pure follow            seq1 {1,3,5}  alternate (flip odd rungs)
//   seq2 {2,3}   follow,follow,flip,flip,follow,follow   seq3 {3,4,5}  follow×3, flip×3
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:1,2451:1,2443:1,2415:1,2448:1,2265:1,1975:1,2149:1,2313:1,2319:1};

// ---- build 1-min candles per asset, then the follow-win stream for RF2-LEAD and RF3-boundary ----
// RF2-LEAD: run = 2 same-colour candles (fresh: the one before is opposite); enter at close of the 2nd, follow win =
//           close[B+1] moves in the run direction (close-to-close, matches the live LEAD/paper settlement).
// RF3-boundary: run = 3 same-colour closed; entry candle = next one; follow win = that candle's body direction.
const sig2 = [], sig3 = [];
for (const idS of Object.keys(bars)) {
  if (!NAMES[idS]) continue;
  const raw = bars[idS]; const b10 = new Map(); for (const b of raw) b10.set(b[0], b);
  const t0 = Math.ceil(raw[0][0]/60)*60, t1 = Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M = [];
  for (let t = t0; t <= t1; t += 60) { const f = b10.get(t), l = b10.get(t+50); if (!f||!l) continue; M.push({t,o:f[1],c:l[4]}); }
  const col = i => { const d = Math.sign(M[i].c - M[i].o); return d; };            // +1 green, -1 red, 0 doji
  for (let i = 0; i < M.length; i++) {
    if (i < 3 || i+1 >= M.length) continue;
    if (M[i+1].t !== M[i].t + 60) continue;
    const x = col(i);
    if (x === 0) continue;
    // RF2-LEAD: candles i-1,i same colour x; i-2 opposite (fresh); bet close[i+1] vs close[i]
    if (col(i-1) === x && col(i-2) !== x && M[i].t - M[i-1].t === 60 && M[i-1].t - M[i-2].t === 60) {
      if (M[i+1].c !== M[i].c) sig2.push({ t: M[i+1].t, win: (x > 0 ? M[i+1].c > M[i].c : M[i+1].c < M[i].c) ? 1 : 0 });
    }
    // RF3-boundary: candles i-2,i-1,i same colour x; i-3 opposite (fresh); bet the NEXT candle body (open->close)
    if (i >= 4 && col(i-1) === x && col(i-2) === x && col(i-3) !== x &&
        M[i].t-M[i-1].t===60 && M[i-1].t-M[i-2].t===60 && M[i-2].t-M[i-3].t===60) {
      const e = M[i+1]; if (e.c !== e.o) sig3.push({ t: e.t, win: (x > 0 ? e.c > e.o : e.c < e.o) ? 1 : 0 });
    }
  }
}
const wr = a => a.reduce((s,x)=>s+x.win,0)/a.length;
const pct = x => (100*x).toFixed(2)+'%';

// ---- L6 martingale Monte-Carlo under a flip-sequence, bootstrapping from the follow-win pool (signals ~iid) ----
const SEQS = { seq0:new Set(), seq1:new Set([1,3,5]), seq2:new Set([2,3]), seq3:new Set([3,4,5]) };
const L6_BASEFRAC = 0.0147, L6_MULT = 2.1525, PAY = 0.87, START = 100, TARGET = 200;
// deterministic pool draw by index (Math.random unavailable in workflow ctx, but this is a plain node script → ok)
function game(pool, flipSet) {
  let bal = START, rung = 0, trades = 0;
  while (bal > 0.5 && bal < TARGET && trades < 100000) {
    const w = pool[(Math.random()*pool.length)|0].win;                 // follow-win of a random signal
    const betWin = flipSet.has(rung) ? 1 - w : w;                       // flip rung → bet the inverse
    let base = bal * L6_BASEFRAC, stake = base * Math.pow(L6_MULT, rung);
    if (stake > bal) stake = bal;                                       // rung-5 all-in (no kill)
    trades++;
    if (betWin) { bal += stake * PAY; rung = 0; }
    else { bal -= stake; rung++; if (rung > 5) { bal = 0; break; } if (bal <= 0.5) { bal = 0; break; } }
  }
  return bal >= TARGET ? 'T' : bal <= 0.5 ? 'W' : 'B';
}
function run(pool, label) {
  console.log(`\n=== ${label} · follow-WR ${pct(wr(pool))} · ${pool.length} signals · breakeven ${pct(100/187/100)} ===`);
  console.log(`seq   flip-rungs   P(reach $200)   P(WIPE→$0)   edge-vs-seq0`);
  const N = 30000; const base = {};
  for (const [name, set] of Object.entries(SEQS)) {
    let T=0,W=0; for (let i=0;i<N;i++){ const r=game(pool,set); if(r==='T')T++; else if(r==='W')W++; }
    base[name] = T/N;
    const edge = ((T/N - base.seq0)*100);
    console.log(`${name}  {${[...set].join(',')||'—'}}`.padEnd(20) + `  ${pct(T/N).padStart(7)}       ${pct(W/N).padStart(7)}      ${name==='seq0'?'(baseline)':(edge>=0?'+':'')+edge.toFixed(2)+'pp'}`);
  }
}
console.log(`RF2-LEAD signals: ${sig2.length}  ·  RF3-boundary signals: ${sig3.length}`);
run(sig2, 'RF2-LEAD (current live config)');
run(sig3, 'RF3-boundary (original)');
