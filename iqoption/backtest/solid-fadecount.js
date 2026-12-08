// FADE-COUNT TIMING TEST (user chart observation 2026-07-04): breakout beyond FCB band, then K consecutive
// fade candles ALL still beyond the band → enter at close of fade #K. K=1 = live rule. Settle next close.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const DIG = new Set([1383,2127,2155,2168,2181,2201,2298,2304,2323,2402,2404,2438,2448]);
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const wr = a => { const w = a.filter(Boolean).length, n = a.length; return { w, n, pct: n ? 100 * w / n : 0, ci: n ? 196 * Math.sqrt(.25 / n) : 0 }; };
for (const roster of ['digital-13', 'otc-20']) {
  const SET = roster === 'digital-13' ? DIG : OTC;
  const V = { 1: { is: [], oos: [] }, 2: { is: [], oos: [] }, 3: { is: [], oos: [] }, confirm: { is: [], oos: [] } };
  for (const idS of Object.keys(D.bars)) {
    if (!SET.has(Number(idS))) continue;
    const raw = D.bars[idS]; if (!raw || raw.length < 300) continue;
    const M = new Map(); for (const b of raw) M.set(b[0], b);
    const F = raw.map(b => b[0]);
    const split = F[0] + (F[F.length - 1] - F[0]) * 0.6;
    const bandsAt = t => { let up = null, lo = null;
      for (let k = 2; k <= 120 && (up == null || lo == null); k++) { const j = t - k * 60;
        const a = M.get(j), a1 = M.get(j - 60), a2 = M.get(j - 120), p1 = M.get(j + 60), p2 = M.get(j + 120);
        if (!a || !a1 || !a2 || !p1 || !p2) continue;
        if (up == null && a[2] > a1[2] && a[2] > a2[2] && a[2] > p1[2] && a[2] > p2[2]) up = a[2];
        if (lo == null && a[3] < a1[3] && a[3] < a2[3] && a[3] < p1[3] && a[3] < p2[3]) lo = a[3]; }
      return { up, lo }; };
    for (let i = 128; i < raw.length - 2; i++) {
      const t = F[i];
      if (F[i + 1] !== t + 60) continue;
      const nxt = M.get(t + 60), B = M.get(t); if (!nxt || !B || nxt[4] === B[4]) continue;
      const { up, lo } = bandsAt(t); if (up == null && lo == null) continue;
      for (const K of [1, 2, 3]) {
        // contiguity for A..fades
        let ok = true; for (let k = 1; k <= K; k++) if (F[i - k] !== t - k * 60) { ok = false; break; }
        if (!ok) continue;
        const A = M.get(t - K * 60);
        // LOWER: A red + closes below band; every fade green + still below band
        if (lo != null && A[4] < lo && A[4] < A[1]) {
          let fadesOk = true;
          for (let k = K - 1; k >= 0; k--) { const f = M.get(t - k * 60); if (!(f[4] > f[1] && f[4] < lo)) { fadesOk = false; break; } }
          if (fadesOk) V[K][t >= split ? 'oos' : 'is'].push(nxt[4] < B[4]);
        }
        // HIGHER mirror
        if (up != null && A[4] > up && A[4] > A[1]) {
          let fadesOk = true;
          for (let k = K - 1; k >= 0; k--) { const f = M.get(t - k * 60); if (!(f[4] < f[1] && f[4] > up)) { fadesOk = false; break; } }
          if (fadesOk) V[K][t >= split ? 'oos' : 'is'].push(nxt[4] > B[4]);
        }
      }
      // CONFIRM variant (user chart #2, blue boxes): 1-3 fades beyond band, then current bar B is the RED
      // re-break candle (LOWER: red, close below band) → enter at B's close, settle next.
      for (const nf of [1, 2, 3]) {
        let ok = true; for (let k = 1; k <= nf + 1; k++) if (F[i - k] !== t - k * 60) { ok = false; break; }
        if (!ok) continue;
        const A = M.get(t - (nf + 1) * 60);
        if (lo != null && A[4] < lo && A[4] < A[1] && B[4] < B[1] && B[4] < lo) {
          let fadesOk = true;
          for (let k = nf; k >= 1; k--) { const f = M.get(t - k * 60); if (!(f[4] > f[1] && f[4] < lo)) { fadesOk = false; break; } }
          if (fadesOk) { V.confirm[t >= split ? 'oos' : 'is'].push(nxt[4] < B[4]); break; }
        }
        if (up != null && A[4] > up && A[4] > A[1] && B[4] > B[1] && B[4] > up) {
          let fadesOk = true;
          for (let k = nf; k >= 1; k--) { const f = M.get(t - k * 60); if (!(f[4] < f[1] && f[4] > up)) { fadesOk = false; break; } }
          if (fadesOk) { V.confirm[t >= split ? 'oos' : 'is'].push(nxt[4] > B[4]); break; }
        }
      }
    }
  }
  console.log(`\n=== ${roster} · enter after fade #K (all fades still beyond band) · BE ~53.2% ===`);
  for (const K of [1, 2, 3, 'confirm']) {
    const ri = wr(V[K].is), ro = wr(V[K].oos), ra = wr([...V[K].is, ...V[K].oos]);
    console.log(`  ${String(K).padEnd(7)}: all ${ra.pct.toFixed(1).padStart(5)}% ±${ra.ci.toFixed(1)} (${String(ra.n).padStart(5)}) · IS ${ri.pct.toFixed(1).padStart(5)}% (${ri.n}) · OOS ${ro.pct.toFixed(1).padStart(5)}% (${ro.n})`);
  }
}
