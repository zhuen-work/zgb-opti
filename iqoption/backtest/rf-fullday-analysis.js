// FULL-DAY RUN-FOLLOW REVIEW — 2026-07-08 evening (goal session #2)
// Whole day of RF trades split into eras:
//   PRE-ML  04:29–09:15 UTC (hand gates only; reviewed at midday — 44.4%)
//   ML-ERA  ~10:05 UTC onward (ML gate keep50%+cold, fresh-only, block HYPE, pay>=0.89)
// Questions: did the ML era outperform? where did losses concentrate? what's left to tweak?
const fs = require('fs'), path = require('path');
const L = path.join(__dirname, '..', 'logs');
const all = fs.readFileSync(path.join(L, 'prev-candle-log.jsonl'), 'utf8').trim().split('\n')
  .map(l => { try { return JSON.parse(l); } catch (_) { return null; } }).filter(Boolean)
  .filter(x => x.ts >= '2026-07-08T04:29');
const ML_START = '2026-07-08T10:00';
const eras = { 'PRE-ML (04:29-09:15)': all.filter(t => t.ts < ML_START), 'ML-ERA (10:05→)': all.filter(t => t.ts >= ML_START) };
const pct = (w, n) => n ? (100 * w / n).toFixed(1) + '%' : '-';
const ci = n => n ? (196 * Math.sqrt(.25 / n)).toFixed(1) : '-';

for (const [era, T] of Object.entries(eras)) {
  const W = T.filter(t => t.result === 'WIN').length, Ls = T.filter(t => t.result === 'LOSS').length, TT = T.filter(t => t.result === 'TIE').length;
  const pnl = T.reduce((s, t) => s + (t.pnl || 0), 0);
  console.log(`\n===== ${era} · ${T.length} trades · ${pct(W, W + Ls)} ±${ci(W + Ls)} (${W}W/${Ls}L${TT ? '/' + TT + 'T' : ''}) · net ${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)} =====`);
  // by asset
  const by = {};
  for (const t of T) { (by[t.asset] = by[t.asset] || [0, 0, 0])[t.result === 'WIN' ? 0 : t.result === 'LOSS' ? 1 : 2]++; }
  console.log('  by asset: ' + Object.entries(by).map(([a, [w, l, tt]]) => `${a} ${w}-${l}${tt ? '-' + tt + 'T' : ''}`).sort().join(' · '));
  // by rung
  const byR = {};
  for (const t of T) { (byR[t.streak] = byR[t.streak] || [0, 0])[t.result === 'WIN' ? 0 : 1]++; }
  console.log('  by rung:  ' + Object.keys(byR).sort().map(r => `R${r} ${byR[r][0]}-${byR[r][1]}`).join(' · '));
  // deep streak events (runs of consecutive losses)
  let streaks = [], cur = 0;
  for (const t of T) { if (t.result === 'LOSS') cur++; else { if (cur >= 2) streaks.push(cur); cur = 0; } }
  if (cur >= 2) streaks.push(cur);
  console.log('  loss streaks ≥2: ' + (streaks.length ? streaks.join(', ') : 'none'));
  // by hour (UTC)
  const byH = {};
  for (const t of T) { (byH[t.ts.slice(11, 13)] = byH[t.ts.slice(11, 13)] || [0, 0])[t.result === 'WIN' ? 0 : 1]++; }
  console.log('  by hour:  ' + Object.keys(byH).sort().map(h => `${h}h ${byH[h][0]}-${byH[h][1]}`).join(' · '));
  // implied payout on wins
  const pays = T.filter(t => t.result === 'WIN' && t.stake > 0).map(t => Math.round(t.pnl / t.stake * 100));
  const ph = {}; pays.forEach(p => ph[p] = (ph[p] || 0) + 1);
  console.log('  win payouts: ' + Object.entries(ph).map(([k, v]) => k + '%×' + v).join(' · '));
}

// ML gate live value: hb lines carry "N lbl (X%W)" = ALL signals self-labeled (taken + skipped).
// Aggregate label WR vs taken WR for the ML era. Labels ~ the un-gated signal stream.
const log = fs.readFileSync(path.join(L, 'autotrader.log'), 'utf8').split('\n');
let lblN = 0, lblW = 0, scored = 0, skipped = 0;
for (const l of log) {
  const m = l.match(/ml: (\d+) scored (\d+) skip (\d+) lbl(?: \((\d+)%W\))?/);
  if (m) { scored += +m[1]; skipped += +m[2]; const n = +m[3]; lblN += n; if (m[4] != null) lblW += Math.round(n * +m[4] / 100); }
}
console.log(`\n===== ML gate live tally (from [hb] lines) =====`);
console.log(`  signals scored: ${scored} · skipped: ${skipped} (${scored ? (100 * skipped / scored).toFixed(0) : 0}% skip rate)`);
console.log(`  self-labeled (ALL signals incl. skipped): ${lblN} · label WR ≈ ${pct(lblW, lblN)}  ← the un-gated stream`);
const mlT = eras['ML-ERA (10:05→)'];
const mW = mlT.filter(t => t.result === 'WIN').length, mL = mlT.filter(t => t.result === 'LOSS').length;
console.log(`  TAKEN trades WR: ${pct(mW, mW + mL)} (${mW}W/${mL}L)  ← after gates`);
console.log(`  gate edge live ≈ ${((mW / (mW + mL) - lblW / lblN) * 100).toFixed(1)}pp (small n — direction, not proof)`);
