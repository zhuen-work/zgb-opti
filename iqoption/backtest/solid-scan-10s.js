// SOLID RESEARCH phase 4b — sub-minute (Blitz) structure scan on 10s bars. Horizons 10s/30s/60s.
// Patterns per asset, IS/OOS 60/40: lag1 follow, run2/run3 follow, bigmove follow/oppose, c2c sign follow.
// Blitz payout ~90% on these OTC actives → BE 52.6%.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const ASSETS = D.assets, TF = 10;
const wr = a => { const w = a.filter(Boolean).length, n = a.length; return { w, n, pct: n ? 100 * w / n : 0, ci: n ? 196 * Math.sqrt(0.25 / n) : 0 }; };
const HORIZONS = [1, 3, 6];  // bars ahead → 10s, 30s, 60s expiry
const out = [];
const pool = {};
for (const idS of Object.keys(D.bars)) {
  const raw = D.bars[idS]; if (!raw || raw.length < 20000) continue;
  const name = ASSETS[idS] || idS;
  const F = raw.map(b => b[0]), O = raw.map(b => b[1]), H = raw.map(b => b[2]), L = raw.map(b => b[3]), C = raw.map(b => b[4]);
  const n = raw.length, split = F[0] + (F[n - 1] - F[0]) * 0.6;
  const atr = new Array(n).fill(null); { let a = null; for (let i = 1; i < n; i++) { const tr = Math.max(H[i] - L[i], Math.abs(H[i] - C[i - 1]), Math.abs(L[i] - C[i - 1])); a = a == null ? tr : (a * 13 + tr) / 14; if (i >= 14) atr[i] = a; } }
  const col = i => C[i] > O[i] ? 1 : C[i] < O[i] ? -1 : 0;
  for (const hz of HORIZONS) {
    const P = { lag1: { is: [], oos: [] }, run2: { is: [], oos: [] }, run3: { is: [], oos: [] }, big15: { is: [], oos: [] }, c2c: { is: [], oos: [] } };
    for (let i = 3; i < n - hz; i++) {
      if (F[i + hz] !== F[i] + hz * TF || F[i] !== F[i - 1] + TF || F[i - 1] !== F[i - 2] + TF || F[i - 2] !== F[i - 3] + TF) continue;
      const settle = C[i + hz]; if (settle === C[i]) continue;
      const upN = settle > C[i] ? 1 : -1;
      const c0 = col(i), c1 = col(i - 1), c2 = col(i - 2);
      const bk = F[i] >= split ? 'oos' : 'is';
      if (c0 !== 0) P.lag1[bk].push(upN === c0);
      if (c0 !== 0 && c1 === c0) P.run2[bk].push(upN === c0);
      if (c0 !== 0 && c1 === c0 && c2 === c0) P.run3[bk].push(upN === c0);
      if (atr[i] && Math.abs(C[i] - O[i]) >= 1.5 * atr[i] && c0 !== 0) P.big15[bk].push(upN === c0);   // FOLLOW big move (report <50 = reversion edge)
      const d = C[i] - C[i - 1]; if (d !== 0) P.c2c[bk].push(upN === (d > 0 ? 1 : -1));
    }
    for (const [pat, v] of Object.entries(P)) {
      const key = pat + '@' + hz * TF + 's';
      if (!pool[key]) pool[key] = { is: [], oos: [] };
      pool[key].is.push(...v.is); pool[key].oos.push(...v.oos);
      const ri = wr(v.is), ro = wr(v.oos);
      if (ri.n >= 500 && ro.n >= 500 && Math.abs(ri.pct - 50) >= 2 && Math.abs(ro.pct - 50) >= 2 && Math.sign(ri.pct - 50) === Math.sign(ro.pct - 50))
        out.push({ name, key, ri, ro, ra: wr([...v.is, ...v.oos]) });
    }
  }
}
console.log(`\n===== BLITZ 10s-bar STRUCTURE SCAN · 10 OTC actives · 7d · BE(90% payout) 52.6% =====`);
console.log('--- pooled (all assets) ---');
for (const [key, v] of Object.entries(pool)) { const ri = wr(v.is), ro = wr(v.oos);
  console.log(`  ${key.padEnd(12)} IS ${ri.pct.toFixed(2).padStart(6)}% ±${ri.ci.toFixed(2)} (${String(ri.n).padStart(7)}) · OOS ${ro.pct.toFixed(2).padStart(6)}% ±${ro.ci.toFixed(2)} (${String(ro.n).padStart(7)})`); }
console.log(`\n--- per-asset survivors (|bias|>=2pp IS+OOS, n>=500 each) ---${out.length ? '' : ' none'}`);
out.sort((a, b) => Math.abs(b.ra.pct - 50) - Math.abs(a.ra.pct - 50));
for (const r of out) console.log(`  ${String(r.name).padEnd(14)} ${r.key.padEnd(12)} all ${r.ra.pct.toFixed(1).padStart(5)}% (${r.ra.n}) · IS ${r.ri.pct.toFixed(1).padStart(5)}% (${r.ri.n}) · OOS ${r.ro.pct.toFixed(1).padStart(5)}% (${r.ro.n})`);
console.log('');
