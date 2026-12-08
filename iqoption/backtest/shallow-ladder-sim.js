// SHALLOW LADDER CHECK — 2026-07-09 (user: "3 or 4 levels max so it's easier to recover?")
// Trade-off: kill@3 loses ~11% of anchor per kill but kills 12.5% of ladders; kill@5 loses ~58% but kills 3.1%.
// Same iid coin flips (verified), same EV — which SHAPE reaches daily targets more often?
// Also tests bigger-base shallow ladders ("recover faster") and the ONE-TARGET day frame: P(+10% before -20%).
const CONFIGS = {
  'L6 kill@5 (recommended)': { unit: 0.0146875, mult: 2.1525, kill: 5 },
  'L6 kill@4':               { unit: 0.0146875, mult: 2.1525, kill: 4 },
  'L6 kill@3  (user ask)':   { unit: 0.0146875, mult: 2.1525, kill: 3 },
  'L7 kill@6':               { unit: 0.006845,  mult: 2.155,  kill: 6 },
  'L7 kill@5':               { unit: 0.006845,  mult: 2.155,  kill: 5 },
  'L7 kill@4':               { unit: 0.006845,  mult: 2.155,  kill: 4 },
  'L7 kill@3':               { unit: 0.006845,  mult: 2.155,  kill: 3 },
  'big-base 3%, kill@3':     { unit: 0.03,      mult: 2.1525, kill: 3 },
  'big-base 3%, kill@4':     { unit: 0.03,      mult: 2.1525, kill: 4 },
  'no-kill L6 (old)':        { unit: 0.0146875, mult: 2.1525, kill: 99, maxRung: 6 },
};
const MIN_STAKE = 1, N = 100000, START = 100;

function sim(cfg, p, pay, target, floor, seed) {
  let bal = START, anchor = START, rung = 0, tr = 0, kills = 0, s = seed;
  const rnd = () => { s = (s * 1103515245 + 12345) & 0x7fffffff; return s / 0x7fffffff; };
  const maxR = cfg.maxRung || cfg.kill + 1;
  while (tr < 50000) {
    const stake = Math.max(MIN_STAKE, Math.min(bal, +(cfg.unit * anchor * Math.pow(cfg.mult, rung)).toFixed(2)));
    if (stake > bal || bal < MIN_STAKE) return { hit: false, tr, kills };
    tr++;
    if (rnd() < p) { bal += pay * stake; rung = 0; anchor = bal; }
    else { bal -= stake; rung++;
      if (rung >= cfg.kill || rung >= maxR) { kills++; rung = 0; anchor = bal; } }
    if (bal >= START * target) return { hit: true, tr, kills };
    if (bal <= START * floor) return { hit: false, tr, kills };
  }
  return { hit: false, tr, kills };
}

for (const p of [0.505, 0.495]) {
  console.log(`\n===== WR ${p} · payout 88% · daily frame: P(+10% before −20%) and P(+20% before −40%) =====`);
  console.log('  config                     P(+10/-20)  P(+20/-40)  med-trades  kills/1k  avg kill cost');
  for (const [name, cfg] of Object.entries(CONFIGS)) {
    let hA = 0, hB = 0, trs = [], kSum = 0, trSum = 0;
    for (let i = 0; i < N; i++) { const r = sim(cfg, p, 0.88, 1.10, 0.80, i * 7919 + 3); if (r.hit) hA++; trs.push(r.tr); kSum += r.kills; trSum += r.tr; }
    for (let i = 0; i < N; i++) { const r = sim(cfg, p, 0.88, 1.20, 0.60, i * 104729 + 17); if (r.hit) hB++; }
    trs.sort((a, b) => a - b);
    // kill cost as % of anchor: sum of rungs 0..kill-1
    let kc = 0; for (let k = 0; k < Math.min(cfg.kill, 6); k++) kc += cfg.unit * Math.pow(cfg.mult, k);
    console.log(`  ${name.padEnd(26)} ${(100*hA/N).toFixed(1).padStart(8)}%  ${(100*hB/N).toFixed(1).padStart(8)}%  ${String(trs[N/2|0]).padStart(8)}  ${(1000*kSum/trSum).toFixed(1).padStart(7)}   ${(100*kc).toFixed(1)}%`);
  }
}
