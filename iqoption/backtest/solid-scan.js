// SOLID RESEARCH phase 2 — raw feed-bias scan. Hunts for GENUINE per-asset structure (broker-synthetic OTC
// books may autocorrelate) instead of pattern-mining noise. All stats IS/OOS split 60/40 by time.
//   1. lag-1 colour persistence: P(next colour == this colour)   (momentum vs mean-reversion)
//   2. after-2-run and after-3-run continuation
//   3. big-candle reversion: P(next opposes) after |body| >= 1.5×ATR
//   4. next-candle direction vs prior CLOSE-to-CLOSE move sign (tick-level drift)
// Prints only asset×pattern cells that clear |bias| >= BIAS_MIN in BOTH IS and OOS with n >= NMIN each.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const ASSETS = D.assets;
const BIAS_MIN = Number(process.env.BIAS_MIN || 2.0);   // percentage points from 50
const NMIN = Number(process.env.NMIN || 800);
const wr = a => { const w = a.filter(Boolean).length, n = a.length; return { w, n, pct: n ? 100 * w / n : 0, ci: n ? 196 * Math.sqrt(0.25 / n) : 0 }; };
const rows = [];
for (const idS of Object.keys(D.bars)) {
  const raw = D.bars[idS]; if (!raw || raw.length < 5000) continue;
  const name = ASSETS[idS] || idS;
  const F = raw.map(b => b[0]), O = raw.map(b => b[1]), H = raw.map(b => b[2]), L = raw.map(b => b[3]), C = raw.map(b => b[4]);
  const n = raw.length, tMin = F[0], tMax = F[n - 1], split = tMin + (tMax - tMin) * 0.6;
  const atr = new Array(n).fill(null); { let a = null; for (let i = 1; i < n; i++) { const tr = Math.max(H[i] - L[i], Math.abs(H[i] - C[i - 1]), Math.abs(L[i] - C[i - 1])); a = a == null ? tr : (a * 13 + tr) / 14; if (i >= 14) atr[i] = a; } }
  const col = i => C[i] > O[i] ? 1 : C[i] < O[i] ? -1 : 0;
  const P = { lag1: { is: [], oos: [] }, run2: { is: [], oos: [] }, run3: { is: [], oos: [] }, bigrev: { is: [], oos: [] }, c2c: { is: [], oos: [] } };
  for (let i = 3; i < n - 1; i++) {
    if (F[i + 1] !== F[i] + 60 || F[i] !== F[i - 1] + 60 || F[i - 1] !== F[i - 2] + 60 || F[i - 2] !== F[i - 3] + 60) continue;
    const c0 = col(i), c1 = col(i - 1), c2 = col(i - 2), cn = col(i + 1);
    if (cn === 0) continue;
    const bk = F[i] >= split ? 'oos' : 'is';
    if (c0 !== 0) P.lag1[bk].push(cn === c0);                       // follow
    if (c0 !== 0 && c1 === c0) P.run2[bk].push(cn === c0);          // follow after 2-run
    if (c0 !== 0 && c1 === c0 && c2 === c0) P.run3[bk].push(cn === c0);
    if (atr[i] && Math.abs(C[i] - O[i]) >= 1.5 * atr[i] && c0 !== 0) P.bigrev[bk].push(cn === -c0); // reversion
    const d = C[i] - C[i - 1]; if (d !== 0) P.c2c[bk].push((C[i + 1] - C[i] > 0 ? 1 : -1) === (d > 0 ? 1 : -1));
  }
  for (const [pat, v] of Object.entries(P)) {
    const ri = wr(v.is), ro = wr(v.oos), ra = wr([...v.is, ...v.oos]);
    if (ri.n >= NMIN && ro.n >= NMIN && Math.abs(ri.pct - 50) >= BIAS_MIN && Math.abs(ro.pct - 50) >= BIAS_MIN && Math.sign(ri.pct - 50) === Math.sign(ro.pct - 50))
      rows.push({ name, pat, ra, ri, ro });
  }
}
rows.sort((a, b) => Math.abs(b.ra.pct - 50) - Math.abs(a.ra.pct - 50));
console.log(`\n===== FEED BIAS SCAN · |bias|>=${BIAS_MIN}pp in BOTH IS+OOS · n>=${NMIN} each =====`);
console.log(`pattern key: lag1=follow prev colour · run2/run3=follow after N-run · bigrev=oppose after 1.5ATR candle · c2c=follow close-to-close sign\n`);
if (!rows.length) console.log('  (nothing clears the bar)');
for (const r of rows) console.log(`  ${String(r.name).padEnd(14)} ${r.pat.padEnd(7)} all ${r.ra.pct.toFixed(1).padStart(5)}% ±${r.ra.ci.toFixed(1)} (${r.ra.n}) · IS ${r.ri.pct.toFixed(1).padStart(5)}% (${r.ri.n}) · OOS ${r.ro.pct.toFixed(1).padStart(5)}% (${r.ro.n})`);
console.log('');
