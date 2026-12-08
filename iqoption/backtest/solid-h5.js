// SOLID RESEARCH phase 3 — 5-min horizon scan + FCB multi-gate stack search (IS-picked, OOS-validated).
// Part A: aggregate cached 1-min bars to 5-min; test colour persistence / run-follow / big-rev at 5-min expiry.
// Part B: on the phase-1 FCB signal set, greedy-stack gates chosen ONLY on IS, then report untouched OOS.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const ASSETS = D.assets;
const wr = a => { const w = a.filter(Boolean).length, n = a.length; return { w, n, pct: n ? 100 * w / n : 0, ci: n ? 196 * Math.sqrt(0.25 / n) : 0 }; };

// ── Part A: 5-min bars ─────────────────────────────────────────────────────────
console.log('\n===== PART A · 5-min horizon patterns (pooled + per-asset survivors) =====');
const pool = { lag1: { is: [], oos: [] }, run2: { is: [], oos: [] }, bigrev: { is: [], oos: [] } };
const perAsset = [];
for (const idS of Object.keys(D.bars)) {
  const raw = D.bars[idS]; if (!raw || raw.length < 5000) continue;
  // aggregate to 5-min buckets aligned to 300s
  const agg = new Map();
  for (const [f, o, h, l, c] of raw) { const b = f - (f % 300); let v = agg.get(b);
    if (!v) agg.set(b, { o, h, l, c, last: f }); else { if (f > v.last) { v.c = c; v.last = f; } if (h > v.h) v.h = h; if (l < v.l) v.l = l; } }
  const F = [...agg.keys()].sort((a, b) => a - b); const B = F.map(f => agg.get(f));
  const n = F.length; if (n < 1000) continue;
  const split = F[0] + (F[n - 1] - F[0]) * 0.6;
  const col = i => B[i].c > B[i].o ? 1 : B[i].c < B[i].o ? -1 : 0;
  const atr = new Array(n).fill(null); { let a = null; for (let i = 1; i < n; i++) { const tr = Math.max(B[i].h - B[i].l, Math.abs(B[i].h - B[i - 1].c), Math.abs(B[i].l - B[i - 1].c)); a = a == null ? tr : (a * 13 + tr) / 14; if (i >= 14) atr[i] = a; } }
  const P = { lag1: { is: [], oos: [] }, run2: { is: [], oos: [] }, bigrev: { is: [], oos: [] } };
  for (let i = 2; i < n - 1; i++) {
    if (F[i + 1] !== F[i] + 300 || F[i] !== F[i - 1] + 300 || F[i - 1] !== F[i - 2] + 300) continue;
    const c0 = col(i), c1 = col(i - 1), cn = col(i + 1); if (cn === 0) continue;
    const bk = F[i] >= split ? 'oos' : 'is';
    if (c0 !== 0) P.lag1[bk].push(cn === c0);
    if (c0 !== 0 && c1 === c0) P.run2[bk].push(cn === c0);
    if (atr[i] && Math.abs(B[i].c - B[i].o) >= 1.5 * atr[i] && c0 !== 0) P.bigrev[bk].push(cn === -c0);
  }
  for (const k of Object.keys(pool)) { pool[k].is.push(...P[k].is); pool[k].oos.push(...P[k].oos); }
  for (const [pat, v] of Object.entries(P)) { const ri = wr(v.is), ro = wr(v.oos);
    if (ri.n >= 200 && ro.n >= 200 && Math.abs(ri.pct - 50) >= 2 && Math.abs(ro.pct - 50) >= 2 && Math.sign(ri.pct - 50) === Math.sign(ro.pct - 50))
      perAsset.push({ name: ASSETS[idS] || idS, pat, ri, ro }); }
}
for (const [pat, v] of Object.entries(pool)) { const ri = wr(v.is), ro = wr(v.oos);
  console.log(`  pooled ${pat.padEnd(7)} IS ${ri.pct.toFixed(1)}% ±${ri.ci.toFixed(1)} (${ri.n}) · OOS ${ro.pct.toFixed(1)}% ±${ro.ci.toFixed(1)} (${ro.n})`); }
console.log(`  per-asset survivors (|bias|>=2pp IS+OOS, n>=200):${perAsset.length ? '' : ' none'}`);
for (const r of perAsset) console.log(`    ${String(r.name).padEnd(14)} ${r.pat.padEnd(7)} IS ${r.ri.pct.toFixed(1)}% (${r.ri.n}) · OOS ${r.ro.pct.toFixed(1)}% (${r.ro.n})`);

// ── Part B: FCB multi-gate stack, IS-greedy, OOS-validated ────────────────────
console.log('\n===== PART B · FCB gate-stack search (greedy on IS only, n_IS>=1500 floor) =====');
// rebuild the FCB signal set (same as solid-sweep, condensed)
function emaArr(a, n) { const k = 2 / (n + 1); const o = new Array(a.length); let e = a[0]; for (let i = 0; i < a.length; i++) { e = i ? a[i] * k + e * (1 - k) : a[0]; o[i] = e; } return o; }
function smaAt(a, i, n) { if (i + 1 < n) return null; let s = 0; for (let k = i - n + 1; k <= i; k++) s += a[k]; return s / n; }
const signals = [];
let tMin = Infinity, tMax = -Infinity;
for (const idS of Object.keys(D.bars)) {
  const raw = D.bars[idS]; if (!raw || raw.length < 300) continue;
  const M = new Map(); for (const b of raw) M.set(b[0], b);
  const F = raw.map(b => b[0]), O = raw.map(b => b[1]), H = raw.map(b => b[2]), L = raw.map(b => b[3]), C = raw.map(b => b[4]);
  const atr = new Array(raw.length).fill(null); { let a = null; for (let i = 1; i < raw.length; i++) { const tr = Math.max(H[i] - L[i], Math.abs(H[i] - C[i - 1]), Math.abs(L[i] - C[i - 1])); a = a == null ? tr : (a * 13 + tr) / 14; if (i >= 14) atr[i] = a; } }
  for (let i = 125, len = raw.length; i < len - 2; i++) {
    const t = F[i]; if (F[i - 1] !== t - 60 || F[i + 1] !== t + 60) continue;
    const oB = O[i], cB = C[i], oA = O[i - 1], cA = C[i - 1];
    let upper = null, lower = null;
    for (let k = 2; k <= 120 && (upper == null || lower == null); k++) { const j = t - k * 60;
      const a = M.get(j), a1 = M.get(j - 60), a2 = M.get(j - 120), p1 = M.get(j + 60), p2 = M.get(j + 120);
      if (!a || !a1 || !a2 || !p1 || !p2) continue;
      if (upper == null && a[2] > a1[2] && a[2] > a2[2] && a[2] > p1[2] && a[2] > p2[2]) upper = a[2];
      if (lower == null && a[3] < a1[3] && a[3] < a2[3] && a[3] < p1[3] && a[3] < p2[3]) lower = a[3]; }
    let dir = null, band = null;
    if (lower != null && cA < lower && cA < oA && cB > oB && cB < lower) { dir = 'LOWER'; band = lower; }
    else if (upper != null && cA > upper && cA > oA && cB < oB && cB > upper) { dir = 'HIGHER'; band = upper; }
    if (!dir) continue;
    const nxt = M.get(t + 60); if (!nxt || nxt[4] === cB) continue;
    const win1 = dir === 'LOWER' ? nxt[4] < cB : nxt[4] > cB;
    const cmoAt = (endI, nn) => { let su = 0, sd = 0; for (let k = 0; k < nn; k++) { const d = C[endI - k] - C[endI - k - 1]; if (d > 0) su += d; else sd += -d; } const den = su + sd; return den === 0 ? 0 : 100 * (su - sd) / den; };
    const cmo9 = cmoAt(i, 9);
    const m5 = smaAt(C, i, 5), m20 = smaAt(C, i, 20);
    let sd20 = null; if (m20 != null) { let s = 0; for (let k = i - 19; k <= i; k++) s += (C[k] - m20) ** 2; sd20 = Math.sqrt(s / 20); }
    const at = atr[i];
    let run = 0; for (let k = i - 1; k > i - 12 && k >= 0; k--) { const g = C[k] > O[k] ? 1 : C[k] < O[k] ? -1 : 0; const gA = cA > oA ? 1 : -1; if (g === gA) run++; else break; }
    signals.push({ t, dir, win1,
      g_cmo50: (dir === 'HIGHER' ? cmo9 <= 50 : cmo9 >= -50),
      g_cmo40: (dir === 'HIGHER' ? cmo9 <= 40 : cmo9 >= -40),
      g_ma5: m5 != null && (dir === 'LOWER' ? cB < m5 : cB > m5),
      g_bodyA1: at != null && Math.abs(cA - oA) / at >= 1,
      g_bodyB05: at != null && Math.abs(cB - oB) / at <= 0.5,
      g_run2: run <= 2,
      g_z15: sd20 != null && Math.abs((cB - m20) / sd20) >= 1.5,
      g_beyond03: at != null && Math.abs(cB - band) / at >= 0.3,
      g_retr05: (band !== cA) && Math.max(0, (dir === 'LOWER' ? (cB - cA) / (band - cA) : (cA - cB) / (cA - band))) <= 0.5,
      g_stack: m5 != null && m20 != null && (dir === 'LOWER' ? m5 < m20 : m5 > m20),
    });
    if (t < tMin) tMin = t; if (t > tMax) tMax = t;
  }
}
const SPLIT = tMin + (tMax - tMin) * 0.6;
const GATES = ['g_cmo50', 'g_cmo40', 'g_ma5', 'g_bodyA1', 'g_bodyB05', 'g_run2', 'g_z15', 'g_beyond03', 'g_retr05', 'g_stack'];
let active = [], cur = signals;
const isWR = sel => wr(sel.filter(s => s.t < SPLIT).map(s => s.win1));
const oosWR = sel => wr(sel.filter(s => s.t >= SPLIT).map(s => s.win1));
console.log(`  start: all F1 · IS ${isWR(cur).pct.toFixed(2)}% (${isWR(cur).n}) · OOS ${oosWR(cur).pct.toFixed(2)}% (${oosWR(cur).n})`);
for (let step = 0; step < 4; step++) {
  let best = null;
  for (const g of GATES) { if (active.includes(g)) continue;
    const sel = cur.filter(s => s[g]); const r = isWR(sel);
    if (r.n < 1500) continue;
    if (!best || r.pct > best.r.pct) best = { g, sel, r }; }
  if (!best || best.r.pct <= isWR(cur).pct + 0.05) { console.log(`  (no further IS gain at step ${step + 1})`); break; }
  active.push(best.g); cur = best.sel;
  console.log(`  +${best.g.padEnd(11)} → IS ${best.r.pct.toFixed(2)}% (${best.r.n}) · OOS ${oosWR(cur).pct.toFixed(2)}% (${oosWR(cur).n})   [stack: ${active.join('+')}]`);
}
const fin = oosWR(cur);
console.log(`  FINAL stacked OOS: ${fin.pct.toFixed(2)}% ±${fin.ci.toFixed(2)} (${fin.n})  — needs >=53.5% to clear BE\n`);
