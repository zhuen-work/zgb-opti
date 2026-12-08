// Prints per-MYT-hour winrate table from logs/system-stats.json byHour bucket.
// Usage: node tools/hour-stats.js
const fs = require('fs');
const path = require('path');
const F = path.join(__dirname, '..', 'logs', 'system-stats.json');
let s;
try { s = JSON.parse(fs.readFileSync(F, 'utf8')); } catch (e) { console.error('cannot read', F, e.message); process.exit(1); }
const by = s.byHour || {};
const wr = (W, L) => { const n = W + L; return n ? (W / n * 100).toFixed(1) + '%' : '   n/a'; };
const rows = [];
for (let h = 0; h < 24; h++) {
  const k = String(h).padStart(2, '0');
  const r = by[k] || { W: 0, L: 0, T: 0 };
  rows.push({ h: k, W: r.W, L: r.L, n: r.W + r.L, wr: r.W + r.L > 0 ? r.W / (r.W + r.L) : null });
}
const totalN = rows.reduce((a, r) => a + r.n, 0);
console.log(`=========== PER-HOUR WINRATE (MYT) ===========`);
console.log(`Total trades: ${totalN}  (overall ${s.W}W/${s.L}L · ${wr(s.W, s.L)})`);
console.log('');
console.log('  hour   trades   W/L      winrate');
console.log('  ----   ------   ----     -------');
for (const r of rows) {
  if (r.n === 0) continue;
  const bar = r.wr !== null ? Math.round(r.wr * 20) : 0;
  const visual = '█'.repeat(Math.min(bar, 20)) + '░'.repeat(Math.max(0, 20 - bar));
  console.log(`  ${r.h}:00    ${String(r.n).padStart(4)}   ${String(r.W)+'/'+String(r.L)}      ${(r.wr !== null ? (r.wr * 100).toFixed(1) + '%' : 'n/a').padStart(7)}   ${visual}`);
}
console.log('');
// Best hour summary
const ranked = rows.filter(r => r.n >= 3).sort((a, b) => (b.wr || 0) - (a.wr || 0));
if (ranked.length > 0) {
  console.log('Top hours by winrate (≥3 trades):');
  for (const r of ranked.slice(0, 5)) {
    console.log(`  ${r.h}:00   ${r.W}/${r.L} (${(r.wr * 100).toFixed(1)}%)`);
  }
}
console.log('=============================================');
