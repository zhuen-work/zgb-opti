// SOLID RESEARCH phase 1 — offline gate sweep on cached candles (logs/solid-candles.json).
// Replicates the LIVE FCB F1 rule exactly (autotrader.js evalAssetFCB), computes a feature vector per signal,
// then evaluates gate variants on per-entry WR (IS/OOS 60/40) AND a time-ordered L7 martingale kill@6 replay.
// Goal (user 2026-07-04): find a config whose 15-day replay hits ZERO (or near-zero) kill@6 events while
// keeping enough trades/day and WR >= ~53.5% BE.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const ASSETS = D.assets, TF = 60;
const PAY = 0.87;                       // conservative flat payout
const LOOK = 120;                        // FCB band lookback (live default)
const ROSTER = (process.env.ROSTER || 'all').toLowerCase(); // all | digital | otc
const DIGITAL = new Set([1383,2127,2155,2168,2181,2201,2298,2304,2323,2402,2404,2438,2448]);

// ── indicators (computed on closed bars only, causal) ─────────────────────────
function emaArr(a, n) { const k = 2 / (n + 1); const o = new Array(a.length); let e = a[0]; for (let i = 0; i < a.length; i++) { e = i ? a[i] * k + e * (1 - k) : a[0]; o[i] = e; } return o; }
function smaAt(a, i, n) { if (i + 1 < n) return null; let s = 0; for (let k = i - n + 1; k <= i; k++) s += a[k]; return s / n; }
function wilderADXArr(H, L, C, n) {
  const len = H.length, adx = new Array(len).fill(null), pdi = new Array(len).fill(null), mdi = new Array(len).fill(null);
  if (len < 2 * n + 1) return { adx, pdi, mdi };
  let trS = 0, pS = 0, mS = 0;
  const tr = i => Math.max(H[i] - L[i], Math.abs(H[i] - C[i - 1]), Math.abs(L[i] - C[i - 1]));
  const pdm = i => (H[i] - H[i - 1] > L[i - 1] - L[i] && H[i] - H[i - 1] > 0) ? H[i] - H[i - 1] : 0;
  const mdm = i => (L[i - 1] - L[i] > H[i] - H[i - 1] && L[i - 1] - L[i] > 0) ? L[i - 1] - L[i] : 0;
  for (let i = 1; i <= n; i++) { trS += tr(i); pS += pdm(i); mS += mdm(i); }
  let dxSum = 0, dxN = 0, adxV = null;
  for (let i = n + 1; i < len; i++) {
    trS = trS - trS / n + tr(i); pS = pS - pS / n + pdm(i); mS = mS - mS / n + mdm(i);
    const pd = trS ? 100 * pS / trS : 0, md = trS ? 100 * mS / trS : 0;
    const dx = (pd + md) ? 100 * Math.abs(pd - md) / (pd + md) : 0;
    if (adxV == null) { dxSum += dx; dxN++; if (dxN === n) adxV = dxSum / n; }
    else adxV = (adxV * (n - 1) + dx) / n;
    pdi[i] = pd; mdi[i] = md; adx[i] = adxV;
  }
  return { adx, pdi, mdi };
}
function psarArr(H, L) { const n = H.length; const s = new Array(n).fill(null); const trend = new Array(n).fill(null); if (n < 2) return { s, trend };
  let ep = H[0], af = 0.02, t = 'UP'; s[0] = L[0]; trend[0] = 'UP';
  for (let i = 1; i < n; i++) { let ns = s[i - 1] + af * (ep - s[i - 1]);
    if (t === 'UP') { ns = Math.min(ns, L[i - 1], i >= 2 ? L[i - 2] : L[i - 1]);
      if (L[i] < ns) { t = 'DOWN'; s[i] = ep; ep = L[i]; af = 0.02; } else { s[i] = ns; if (H[i] > ep) { ep = H[i]; af = Math.min(af + 0.02, 0.2); } } }
    else { ns = Math.max(ns, H[i - 1], i >= 2 ? H[i - 2] : H[i - 1]);
      if (H[i] > ns) { t = 'UP'; s[i] = ep; ep = H[i]; af = 0.02; } else { s[i] = ns; if (L[i] < ep) { ep = L[i]; af = Math.min(af + 0.02, 0.2); } } }
    trend[i] = t; }
  return { s, trend }; }

// ── signal extraction ──────────────────────────────────────────────────────────
// bars: [from,o,h,l,c] contiguous-indexed. Live FCB uses by-time lookup (gaps fail the pattern);
// we index by time via map to replicate exactly.
const signals = [];
let tMin = Infinity, tMax = -Infinity;
for (const idS of Object.keys(D.bars)) {
  const id = Number(idS);
  if (ROSTER === 'digital' && !DIGITAL.has(id)) continue;
  const raw = D.bars[idS]; if (!raw || raw.length < 300) continue;
  const M = new Map(); for (const b of raw) M.set(b[0], b);
  const O = new Array(raw.length), H = new Array(raw.length), L = new Array(raw.length), C = new Array(raw.length), F = new Array(raw.length);
  raw.forEach((b, i) => { F[i] = b[0]; O[i] = b[1]; H[i] = b[2]; L[i] = b[3]; C[i] = b[4]; });
  const idxByFrom = new Map(); F.forEach((f, i) => idxByFrom.set(f, i));
  // indicator arrays (index-based; used only when bars are near-contiguous which the gap checks enforce)
  const e12 = emaArr(C, 12), e26 = emaArr(C, 26);
  const macdL = C.map((_, i) => e12[i] - e26[i]); const macdS = emaArr(macdL, 9);
  const { adx, pdi, mdi } = wilderADXArr(H, L, C, 14);
  const { trend: psarT } = psarArr(H, L);
  const atr = new Array(raw.length).fill(null); { let a = null; for (let i = 1; i < raw.length; i++) { const tr = Math.max(H[i] - L[i], Math.abs(H[i] - C[i - 1]), Math.abs(L[i] - C[i - 1])); a = a == null ? tr : (a * 13 + tr) / 14; if (i >= 14) atr[i] = a; } }
  for (let i = LOOK + 5; i < raw.length - 2; i++) {
    const t = F[i];                                     // fade candle B = bar i (closed)
    if (F[i - 1] !== t - 60 || F[i + 1] !== t + 60) continue; // need contiguous A and settle candle
    const oB = O[i], cB = C[i], oA = O[i - 1], cA = C[i - 1];
    // fractal bands as of t (centre j <= t-120): scan back by TIME like live
    let upper = null, lower = null;
    for (let k = 2; k <= LOOK && (upper == null || lower == null); k++) {
      const j = t - k * 60;
      const a = M.get(j), a1 = M.get(j - 60), a2 = M.get(j - 120), p1 = M.get(j + 60), p2 = M.get(j + 120);
      if (!a || !a1 || !a2 || !p1 || !p2) continue;
      if (upper == null && a[2] > a1[2] && a[2] > a2[2] && a[2] > p1[2] && a[2] > p2[2]) upper = a[2];
      if (lower == null && a[3] < a1[3] && a[3] < a2[3] && a[3] < p1[3] && a[3] < p2[3]) lower = a[3];
    }
    let dir = null, band = null;
    if (lower != null && cA < lower && cA < oA && cB > oB && cB < lower) { dir = 'LOWER'; band = lower; }
    else if (upper != null && cA > upper && cA > oA && cB < oB && cB > upper) { dir = 'HIGHER'; band = upper; }
    if (!dir) continue;
    const nxt = M.get(t + 60); if (!nxt) continue;
    if (nxt[4] === cB) continue;                        // tie — skipped like live bts
    const win1 = dir === 'LOWER' ? nxt[4] < cB : nxt[4] > cB;
    const n2 = M.get(t + 120);
    const win2 = n2 ? (dir === 'LOWER' ? n2[4] < cB : n2[4] > cB) : null;
    // features (all causal, as of bar i)
    const cmoAt = (endI, n) => { let su = 0, sd = 0; for (let k = 0; k < n; k++) { const d = C[endI - k] - C[endI - k - 1]; if (d > 0) su += d; else sd += -d; } const den = su + sd; return den === 0 ? 0 : 100 * (su - sd) / den; };
    const cmo9 = i >= 10 ? cmoAt(i, 9) : null;
    const m5 = smaAt(C, i, 5), m20 = smaAt(C, i, 20), m60v = smaAt(C, i, 60);
    let sd20 = null; if (i >= 19 && m20 != null) { let s = 0; for (let k = i - 19; k <= i; k++) s += (C[k] - m20) ** 2; sd20 = Math.sqrt(s / 20); }
    const at = atr[i] || null;
    const hourUTC = Math.floor((t % 86400) / 3600);
    const dow = new Date(t * 1000).getUTCDay();
    const bodyB = Math.abs(cB - oB), bodyA = Math.abs(cA - oA);
    // prior run length of same-colour candles ending at A (incl. A)
    let run = 0; for (let k = i - 1; k > i - 12 && k >= 0; k--) { const g = C[k] > O[k] ? 1 : C[k] < O[k] ? -1 : 0; const gA = cA > oA ? 1 : -1; if (g === gA) run++; else break; }
    // 5-min trend: SMA20 of 5-min closes ~ SMA100 of 1-min
    const m100 = smaAt(C, i, 100);
    signals.push({ id, t, dir, win1, win2,
      cmo9, m5ok: m5 != null ? (dir === 'LOWER' ? cB < m5 : cB > m5) : null,
      adx: adx[i], pdi: pdi[i], mdi: mdi[i],
      psarOk: psarT[i] ? (dir === 'LOWER' ? psarT[i] === 'DOWN' : psarT[i] === 'UP') : null,
      macdOk: (dir === 'LOWER' ? (macdL[i] - macdS[i]) < 0 : (macdL[i] - macdS[i]) > 0),
      z20: sd20 ? (cB - m20) / sd20 : null, bw20: (sd20 && m20) ? 4 * sd20 / m20 : null,
      atrP: at && cB ? at / cB : null,
      bodyBr: at ? bodyB / at : null, bodyAr: at ? bodyA / at : null,
      beyond: at ? Math.abs(cB - band) / at : null,     // fade close distance beyond band, in ATR
      retr: (band != null && cA !== band) ? Math.max(0, Math.min(2, (dir === 'LOWER' ? (cB - cA) / (band - cA) : (cA - cB) / (cA - band)))) : null, // fraction of breakout retraced by fade
      hourUTC, dow, run,
      m100ok: m100 != null ? (dir === 'LOWER' ? cB < m100 : cB > m100) : null,
      stack20ok: (m5 != null && m20 != null) ? (dir === 'LOWER' ? m5 < m20 : m5 > m20) : null,
    });
    if (t < tMin) tMin = t; if (t > tMax) tMax = t;
  }
}
signals.sort((a, b) => a.t - b.t || a.id - b.id);
const SPLIT = tMin + (tMax - tMin) * 0.6;
const days = (tMax - tMin) / 86400;

// ── metrics ────────────────────────────────────────────────────────────────────
const wr = arr => { const w = arr.filter(Boolean).length, n = arr.length; return { w, n, pct: n ? 100 * w / n : 0 }; };
// L7 replay on time-ordered union: one position at a time (busy 60s), LS_PAUSE optional.
function replay(sigs, { lsPause = 0, pauseMs = 900, horizon = 1 } = {}) {
  let busy = 0, pauseUntil = 0, streak = 0, kills = 0, trades = 0, W = 0;
  let bal = 1, u = 0.005476, m = 2.155, rung = 0, minBal = 1, peak = 1, maxStreak = 0;
  let bal0 = 1;                                        // balance at start of current ladder cycle
  const killTimes = [];
  for (const s of sigs) {
    if (s.t < busy) continue;
    if (s.t < pauseUntil) continue;
    const win = horizon === 2 ? s.win2 : s.win1; if (win == null) continue;
    busy = s.t + 60 * (horizon + 1); trades++;
    const stake = Math.min(bal, u * bal0 * Math.pow(m, rung));
    if (win) { W++; bal += PAY * stake; streak = 0; rung = 0; bal0 = bal; }
    else { bal -= stake; streak++; rung++;
      if (streak > maxStreak) maxStreak = streak;
      if (lsPause && streak === lsPause) pauseUntil = s.t + pauseMs;
      if (streak >= 6) { kills++; killTimes.push(s.t); streak = 0; rung = 0; bal0 = bal; } }
    if (bal > peak) peak = bal; if (bal / peak < minBal) minBal = bal / peak;
  }
  return { trades, W, wrPct: trades ? 100 * W / trades : 0, kills, killTimes, maxStreak, bal, maxDD: (1 - minBal) * 100 };
}

// conditional WR after k consecutive union losses (clustering probe)
function condWR(sigs) {
  let busy = 0, streak = 0; const byK = {};
  for (const s of sigs) { if (s.t < busy) continue; const win = s.win1; if (win == null) continue; busy = s.t + 120;
    const k = Math.min(streak, 5); (byK[k] = byK[k] || []).push(win);
    if (win) streak = 0; else streak++; }
  return byK;
}

function evalVariant(name, pred, opts = {}) {
  const sel = signals.filter(s => pred(s));
  const is = sel.filter(s => s.t < SPLIT), oos = sel.filter(s => s.t >= SPLIT);
  const rIS = wr(is.map(s => s.win1)), rOOS = wr(oos.map(s => s.win1)), rAll = wr(sel.map(s => s.win1));
  const rep = replay(sel, opts);
  const repP = replay(sel, { ...opts, lsPause: 3 });
  return { name, n: sel.length, perDay: sel.length / days, rIS, rOOS, rAll, rep, repP };
}
function row(v) {
  const f = r => `${r.pct.toFixed(1)}% (${r.w}/${r.n})`;
  console.log(`${v.name.padEnd(34)} ${String(v.rep.trades).padStart(5)}tr ${(v.rep.trades / days).toFixed(0).padStart(3)}/d · WR all ${f(v.rAll).padEnd(16)} IS ${f(v.rIS).padEnd(15)} OOS ${f(v.rOOS).padEnd(15)} · maxLS ${String(v.rep.maxStreak).padStart(2)} · kills ${v.rep.kills} (LSp3: ${v.repP.kills}) · bal x${v.rep.bal.toFixed(2)} DD ${v.rep.maxDD.toFixed(0)}%`);
}

// ── report ─────────────────────────────────────────────────────────────────────
console.log(`\n===== SOLID SWEEP · ${Object.keys(D.bars).length} assets (${ROSTER}) · ${days.toFixed(1)}d · ${signals.length} raw F1 signals · BE ${(100 / (1 + PAY)).toFixed(1)}% =====`);
console.log(`fetched ${D.fetchedAt} · IS/OOS split 60/40 · replay: L7 u=0.548% m=2.155 kill@6 · flat payout ${PAY}\n`);

const V = [];
V.push(evalVariant('RAW FCB F1 (no gates)', () => true));
V.push(evalVariant('LIVE: CMO±50', s => s.cmo9 != null && (s.dir === 'HIGHER' ? s.cmo9 <= 50 : s.cmo9 >= -50)));
const cmo50 = s => s.cmo9 != null && (s.dir === 'HIGHER' ? s.cmo9 <= 50 : s.cmo9 >= -50);
V.push(evalVariant('CMO±40', s => s.cmo9 != null && (s.dir === 'HIGHER' ? s.cmo9 <= 40 : s.cmo9 >= -40)));
V.push(evalVariant('CMO±50 + MA5-side', s => cmo50(s) && s.m5ok === true));
V.push(evalVariant('CMO±50 + PSAR-side', s => cmo50(s) && s.psarOk === true));
V.push(evalVariant('CMO±50 + MACD-side', s => cmo50(s) && s.macdOk === true));
V.push(evalVariant('CMO±50 + ADX dir (DI>ADX)', s => cmo50(s) && s.adx != null && (s.dir === 'HIGHER' ? s.pdi > s.adx : s.mdi > s.adx)));
V.push(evalVariant('CMO±50 + stack m5/m20', s => cmo50(s) && s.stack20ok === true));
V.push(evalVariant('CMO±50 + m100 side', s => cmo50(s) && s.m100ok === true));
V.push(evalVariant('CMO±50 + retr<=0.5', s => cmo50(s) && s.retr != null && s.retr <= 0.5));
V.push(evalVariant('CMO±50 + beyond>=0.3atr', s => cmo50(s) && s.beyond != null && s.beyond >= 0.3));
V.push(evalVariant('CMO±50 + bodyA>=1atr', s => cmo50(s) && s.bodyAr != null && s.bodyAr >= 1));
V.push(evalVariant('CMO±50 + bodyB<=0.5atr', s => cmo50(s) && s.bodyBr != null && s.bodyBr <= 0.5));
V.push(evalVariant('CMO±50 + run<=2', s => cmo50(s) && s.run <= 2));
V.push(evalVariant('CMO±50 + run>=3', s => cmo50(s) && s.run >= 3));
V.push(evalVariant('CMO±50 + |z20|>=1.5', s => cmo50(s) && s.z20 != null && Math.abs(s.z20) >= 1.5));
V.push(evalVariant('CMO±50 + horizon=2min', s => cmo50(s) && s.win2 != null, { horizon: 2 }));
for (const v of V) row(v);

// hour-of-day WR (CMO±50 base)
console.log('\n--- WR by UTC hour (CMO±50, all) ---');
const byH = {}; for (const s of signals.filter(cmo50)) { (byH[s.hourUTC] = byH[s.hourUTC] || []).push(s.win1); }
let line = '';
for (let h = 0; h < 24; h++) { const r = wr(byH[h] || []); line += `${String(h).padStart(2)}h ${r.n ? r.pct.toFixed(0).padStart(3) : '  -'}%(${String(r.n).padStart(3)})  `; if (h % 6 === 5) { console.log(line); line = ''; } }

// day-of-week
console.log('\n--- WR by day-of-week (CMO±50) ---');
const byD = {}; for (const s of signals.filter(cmo50)) { (byD[s.dow] = byD[s.dow] || []).push(s.win1); }
['Sun','Mon','Tue','Wed','Thu','Fri','Sat'].forEach((nm, d) => { const r = wr(byD[d] || []); console.log(`  ${nm} ${r.pct.toFixed(1)}% (${r.w}/${r.n})`); });

// per-asset table (CMO±50)
console.log('\n--- per-asset (CMO±50) IS/OOS ---');
const byA = {}; for (const s of signals.filter(cmo50)) { (byA[s.id] = byA[s.id] || { is: [], oos: [] })[s.t < SPLIT ? 'is' : 'oos'].push(s.win1); }
const rowsA = Object.entries(byA).map(([id, v]) => { const ri = wr(v.is), ro = wr(v.oos), ra = wr([...v.is, ...v.oos]); return { id: Number(id), name: ASSETS[id] || id, ra, ri, ro }; })
  .sort((a, b) => b.ra.pct - a.ra.pct);
for (const r of rowsA) console.log(`  ${String(r.name).padEnd(14)} all ${r.ra.pct.toFixed(1).padStart(5)}% (${String(r.ra.w).padStart(3)}/${String(r.ra.n).padStart(3)}) · IS ${r.ri.pct.toFixed(1).padStart(5)}% (${r.ri.n}) · OOS ${r.ro.pct.toFixed(1).padStart(5)}% (${r.ro.n})`);

// streak clustering: conditional WR after k losses
console.log('\n--- conditional WR after k union losses (CMO±50, busy-filtered) ---');
const ck = condWR(signals.filter(cmo50));
for (const k of Object.keys(ck).sort((a, b) => a - b)) { const r = wr(ck[k]); console.log(`  after ${k} losses: ${r.pct.toFixed(1)}% (${r.w}/${r.n})`); }
console.log('');
