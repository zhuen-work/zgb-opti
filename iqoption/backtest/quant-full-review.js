// QUANT FULL REVIEW — 2026-07-09 (goal: all W/L + streak data → a better strategy)
// Everything in prev-candle-log.jsonl (Jun 15 →): era WRs, streak distribution vs iid expectation, daily P&L shape.
const fs = require('fs'), path = require('path');
const L = path.join(__dirname, '..', 'logs');
const T = fs.readFileSync(path.join(L, 'prev-candle-log.jsonl'), 'utf8').trim().split('\n')
  .map(l => { try { return JSON.parse(l); } catch (_) { return null; } }).filter(Boolean)
  .filter(t => t.result === 'WIN' || t.result === 'LOSS');
const pct = (w, n) => n ? (100 * w / n).toFixed(2) + '%' : '-';

console.log(`\n===== FULL HISTORY · ${T.length} decided trades · ${T[0].ts.slice(0,10)} → ${T[T.length-1].ts.slice(0,10)} =====`);
const W = T.filter(t => t.result === 'WIN').length;
console.log(`lifetime WR: ${pct(W, T.length)} · net pnl $${T.reduce((s,t)=>s+(t.pnl||0),0).toFixed(2)}`);

// eras
const eras = [
  ['digital (Jun15-Jul6)', t => t.ts < '2026-07-07'],
  ['blitz MA-pullback (Jul7-8am)', t => t.ts >= '2026-07-07' && t.ts < '2026-07-08T04:29'],
  ['RF pre-ML (Jul8 04:29-09:15)', t => t.ts >= '2026-07-08T04:29' && t.ts < '2026-07-08T10:00'],
  ['RF ML day1 (Jul8 10:00-14:00)', t => t.ts >= '2026-07-08T10:00' && t.ts < '2026-07-08T14:30'],
  ['RF evening→night (Jul8 14:30→)', t => t.ts >= '2026-07-08T14:30'],
];
console.log('\n--- eras ---');
for (const [name, f] of eras) {
  const a = T.filter(f); if (!a.length) continue;
  const w = a.filter(t => t.result === 'WIN').length;
  const pnl = a.reduce((s, t) => s + (t.pnl || 0), 0);
  console.log(`  ${name.padEnd(32)} ${String(a.length).padStart(4)} trades · ${pct(w, a.length)} · ${pnl>=0?'+':''}$${pnl.toFixed(2)}`);
}

// streak distribution vs iid at the observed p
console.log('\n--- loss-streak distribution (all history) vs iid expectation ---');
const p = W / T.length;
const streaks = {}; let cur = 0, runs = 0;
for (const t of T) { if (t.result === 'LOSS') cur++; else { if (cur > 0) { streaks[cur] = (streaks[cur] || 0) + 1; runs++; } cur = 0; } }
if (cur > 0) { streaks[cur] = (streaks[cur] || 0) + 1; runs++; }
console.log('  len   observed   expected(iid)   ratio');
for (let k = 1; k <= 9; k++) {
  const obs = streaks[k] || 0;
  const exp = runs * Math.pow(1 - p, k - 1) * p; // geometric among loss-runs
  console.log(`  ${String(k).padStart(3)}   ${String(obs).padStart(5)}      ${exp.toFixed(1).padStart(6)}        ${exp > 0 ? (obs / exp).toFixed(2) : '-'}`);
}
// autocorrelation of results (lag-1): P(L|L) vs P(L)
{ let ll = 0, ln = 0;
  for (let i = 1; i < T.length; i++) if (T[i-1].result === 'LOSS') { ln++; if (T[i].result === 'LOSS') ll++; }
  console.log(`  P(L|prev L) = ${pct(ll, ln)} vs baseline P(L) = ${pct(T.length - W, T.length)}  ${Math.abs(ll/ln-(T.length-W)/T.length)<0.02?'→ iid holds':'→ CLUSTERING'}`); }

// daily P&L shape (MYT days)
console.log('\n--- daily P&L (MYT) ---');
const byDay = {};
for (const t of T) { const d = new Date(Date.parse(t.ts) + 8*3600e3).toISOString().slice(0,10); (byDay[d] = byDay[d] || []).push(t); }
for (const [d, a] of Object.entries(byDay)) {
  const w = a.filter(t => t.result === 'WIN').length;
  const pnl = a.reduce((s, t) => s + (t.pnl || 0), 0);
  console.log(`  ${d}  ${String(a.length).padStart(4)} trades · ${pct(w, a.length)} · ${pnl>=0?'+':''}$${pnl.toFixed(2)}`);
}
// stake-weighted: where does the money actually go? WR by stake size (martingale rung proxy)
console.log('\n--- WR and P&L by stake band (all history) ---');
const bands = [[0,2],[2,5],[5,12],[12,30],[30,1e9]];
for (const [lo, hi] of bands) {
  const a = T.filter(t => t.stake >= lo && t.stake < hi);
  if (!a.length) continue;
  const w = a.filter(t => t.result === 'WIN').length;
  const pnl = a.reduce((s, t) => s + (t.pnl || 0), 0);
  console.log(`  $${lo}-${hi === 1e9 ? '∞' : hi}`.padEnd(12) + ` ${String(a.length).padStart(4)} trades · ${pct(w, a.length)} · ${pnl>=0?'+':''}$${pnl.toFixed(2)}`);
}
