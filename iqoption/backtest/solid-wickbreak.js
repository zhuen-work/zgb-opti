// WICK-BREAK rule test (user spec 2026-07-04 22:1x, from chart markup):
//   LOWER: red candle A closes BELOW lower FCB band → 1..MAXF fade candles (close>=open) → signal candle B is RED
//          and closes BELOW the LOWEST WICK (min low) of the fade cluster → enter LOWER at B close, settle next close.
//   HIGHER mirrored (green A above upper band, fades close<=open, B green closes above HIGHEST fade wick).
//   No CMO / ADX gates. Variants: fades-anywhere (spec) vs fades-still-beyond-band. Also L7 kill replay.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const DIG = new Set([1383,2127,2155,2168,2181,2201,2298,2304,2323,2402,2404,2438,2448]);
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const MAXF = 4;
const wr = a => { const w = a.filter(Boolean).length, n = a.length; return { w, n, pct: n ? 100 * w / n : 0, ci: n ? 196 * Math.sqrt(.25 / n) : 0 }; };
function replay(sigs, pay) {
  let busy = 0, streak = 0, kills = 0, trades = 0, W = 0, bal = 1, bal0 = 1, rung = 0, maxLS = 0;
  const u = 0.005476, m = 2.155;
  sigs.sort((a, b) => a.t - b.t);
  for (const s of sigs) { if (s.t < busy) continue; busy = s.t + 120; trades++;
    const stake = Math.min(bal, u * bal0 * Math.pow(m, rung));
    if (s.win) { W++; bal += pay * stake; streak = 0; rung = 0; bal0 = bal; }
    else { bal -= stake; streak++; rung++; if (streak > maxLS) maxLS = streak; if (streak >= 6) { kills++; streak = 0; rung = 0; bal0 = bal; } } }
  return { trades, kills, maxLS, bal, wr: trades ? 100 * W / trades : 0 };
}
for (const roster of ['digital-13', 'otc-20']) {
  const SET = roster === 'digital-13' ? DIG : OTC;
  const V = { spec: { is: [], oos: [], sigs: [] }, below: { is: [], oos: [], sigs: [] } };
  let days = 0;
  for (const idS of Object.keys(D.bars)) {
    if (!SET.has(Number(idS))) continue;
    const raw = D.bars[idS]; if (!raw || raw.length < 300) continue;
    const M = new Map(); for (const b of raw) M.set(b[0], b);
    const F = raw.map(b => b[0]);
    days = Math.max(days, (F[F.length - 1] - F[0]) / 86400);
    const split = F[0] + (F[F.length - 1] - F[0]) * 0.6;
    const bandsAt = t => { let up = null, lo = null;
      for (let k = 2; k <= 120 && (up == null || lo == null); k++) { const j = t - k * 60;
        const a = M.get(j), a1 = M.get(j - 60), a2 = M.get(j - 120), p1 = M.get(j + 60), p2 = M.get(j + 120);
        if (!a || !a1 || !a2 || !p1 || !p2) continue;
        if (up == null && a[2] > a1[2] && a[2] > a2[2] && a[2] > p1[2] && a[2] > p2[2]) up = a[2];
        if (lo == null && a[3] < a1[3] && a[3] < a2[3] && a[3] < p1[3] && a[3] < p2[3]) lo = a[3]; }
      return { up, lo }; };
    // bars: [from,o,h,l,c]
    for (let i = 130; i < raw.length - 2; i++) {
      const t = F[i], B = M.get(t), nxt = M.get(t + 60);
      if (!nxt || F[i + 1] !== t + 60 || nxt[4] === B[4]) continue;
      const { up, lo } = bandsAt(t); if (up == null && lo == null) continue;
      for (const nf of Array.from({ length: MAXF }, (_, x) => x + 1)) {
        let ok = true; for (let k = 1; k <= nf + 1; k++) if (F[i - k] !== t - k * 60) { ok = false; break; }
        if (!ok) break;
        const A = M.get(t - (nf + 1) * 60);
        // LOWER: A red closes below band · nf fades (c>=o) · B red closes below lowest fade wick
        if (lo != null && A[4] < lo && A[4] < A[1] && B[4] < B[1]) {
          let fadesOk = true, lowWick = Infinity, allBelow = true;
          for (let k = nf; k >= 1; k--) { const f = M.get(t - k * 60);
            if (!(f[4] >= f[1])) { fadesOk = false; break; }
            if (f[3] < lowWick) lowWick = f[3]; if (!(f[4] < lo)) allBelow = false; }
          if (fadesOk && B[4] < lowWick) {
            const win = nxt[4] < B[4]; const bk = t >= split ? 'oos' : 'is';
            V.spec[bk].push(win); V.spec.sigs.push({ t, win });
            if (allBelow) { V.below[bk].push(win); V.below.sigs.push({ t, win }); }
            break;
          }
        }
        // HIGHER mirror: A green above band · fades (c<=o) · B green closes above highest fade wick
        if (up != null && A[4] > up && A[4] > A[1] && B[4] > B[1]) {
          let fadesOk = true, hiWick = -Infinity, allAbove = true;
          for (let k = nf; k >= 1; k--) { const f = M.get(t - k * 60);
            if (!(f[4] <= f[1])) { fadesOk = false; break; }
            if (f[2] > hiWick) hiWick = f[2]; if (!(f[4] > up)) allAbove = false; }
          if (fadesOk && B[4] > hiWick) {
            const win = nxt[4] > B[4]; const bk = t >= split ? 'oos' : 'is';
            V.spec[bk].push(win); V.spec.sigs.push({ t, win });
            if (allAbove) { V.below[bk].push(win); V.below.sigs.push({ t, win }); }
            break;
          }
        }
      }
    }
  }
  console.log(`\n=== WICK-BREAK · ${roster} · ${days.toFixed(1)}d · BE ~53.2% ===`);
  for (const [name, v] of Object.entries(V)) {
    const ri = wr(v.is), ro = wr(v.oos), ra = wr([...v.is, ...v.oos]);
    const rep = replay(v.sigs, 0.885);
    console.log(`  ${name === 'spec' ? 'as-specified        ' : 'fades-beyond-band   '} all ${ra.pct.toFixed(1).padStart(5)}% ±${ra.ci.toFixed(1)} (${String(ra.n).padStart(5)}, ${(ra.n / days).toFixed(0)}/d) · IS ${ri.pct.toFixed(1).padStart(5)}% (${ri.n}) · OOS ${ro.pct.toFixed(1).padStart(5)}% (${ro.n}) · L7 replay: ${rep.trades}tr kills ${rep.kills} maxLS ${rep.maxLS}`);
  }
}
