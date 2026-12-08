// RISK ARCHITECTURE SIM — 2026-07-08
// Signal search is closed (no entry >51% out-of-regime; live blitz coin flip at best). The strategy levers that
// remain: payout floor (BE 53.5%@87 -> 52.9%@89) and ladder/kill/stop architecture. Quantify configs:
// metric = P(reach +20% target before falling to -50%), P(+10% before -30%), kills per 1k trades, median trades to outcome.
// Trades are iid Bernoulli(p) — validated: no autocorrelation/edge found in 3 backtest rounds + holdout.
const CONFIGS = {
  'L6 kill@5':        { unit: 0.0146875, mult: 2.1525, maxRung: 6, kill: 5 },
  'L6 no-kill (all-in)': { unit: 0.0146875, mult: 2.1525, maxRung: 6, kill: 99 },
  'L7 kill@6':        { unit: 0.006845,  mult: 2.155,  maxRung: 7, kill: 6 },
  'L7 kill@5':        { unit: 0.006845,  mult: 2.155,  maxRung: 7, kill: 5 },
  'L7 kill@4':        { unit: 0.006845,  mult: 2.155,  maxRung: 7, kill: 4 },
  'flat 1% (no mart)': { unit: 0.01, mult: 1, maxRung: 1, kill: 99 },
};
const MIN_STAKE = 1;
const N_RUNS = 100000;
const START = 100;

function simulate(cfg, p, pay, target, floor, seed) {
  // returns {hitTarget, wiped, trades, kills}
  let bal = START, anchor = START, rung = 0, streak = 0, trades = 0, kills = 0;
  let s = seed;
  const rnd = () => { s = (s * 1103515245 + 12345) & 0x7fffffff; return s / 0x7fffffff; };
  while (trades < 100000) {
    const stake = Math.max(MIN_STAKE, Math.min(bal, cfg.unit * anchor * Math.pow(cfg.mult, rung)));
    if (stake > bal || bal < MIN_STAKE) return { hitTarget: false, wiped: true, trades, kills };
    trades++;
    if (rnd() < p) { bal += pay * stake; streak = 0; rung = 0; anchor = bal; }
    else {
      bal -= stake; streak++; rung++;
      if (streak >= cfg.kill || rung >= cfg.maxRung) { kills++; streak = 0; rung = 0; anchor = bal; }
    }
    if (bal >= START * target) return { hitTarget: true, wiped: false, trades, kills };
    if (bal <= START * floor) return { hitTarget: false, wiped: true, trades, kills };
  }
  return { hitTarget: false, wiped: false, trades, kills };
}

for (const [pLabel, p] of Object.entries({ 'p=0.495': 0.495, 'p=0.505': 0.505 })) {
  for (const pay of [0.87, 0.89]) {
    console.log(`\n===== WR ${pLabel} · payout ${(pay*100).toFixed(0)}% · start $100 =====`);
    console.log('  config                P(+20% b4 -50%)  P(+10% b4 -30%)  med trades  kills/1k');
    for (const [name, cfg] of Object.entries(CONFIGS)) {
      let hitA = 0, tA = [], kSum = 0, trSum = 0;
      for (let i = 0; i < N_RUNS; i++) { const r = simulate(cfg, p, pay, 1.2, 0.5, i*7919+13); if (r.hitTarget) hitA++; tA.push(r.trades); kSum += r.kills; trSum += r.trades; }
      let hitB = 0;
      for (let i = 0; i < N_RUNS; i++) { const r = simulate(cfg, p, pay, 1.1, 0.7, i*104729+31); if (r.hitTarget) hitB++; }
      tA.sort((a,b)=>a-b);
      console.log(`  ${name.padEnd(20)} ${(100*hitA/N_RUNS).toFixed(1).padStart(10)}%      ${(100*hitB/N_RUNS).toFixed(1).padStart(10)}%     ${String(tA[Math.floor(N_RUNS/2)]).padStart(6)}    ${(1000*kSum/trSum).toFixed(1).padStart(6)}`);
    }
  }
}
console.log('\n(iid trades; MIN_STAKE $1 floor on $100 start = 1% — matches live constraint at ~$100 balances)');
