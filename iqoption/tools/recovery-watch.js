// Recovery-sequence watchdog. Runs in the background alongside a live autotrader session and EXITS (which notifies the
// operator/agent) the moment the recovery sequence misbehaves — so problems surface without anyone having to notice them.
//
// Signals (read-only — never trades, never touches the bot):
//   • RECOVERY STALL  — loss-streak >=1 but no recovery trade placed/settled for > STALL_MIN minutes (the FR40/SOL
//                       "locked asset went untradeable / fallback starved" pattern). lastPlaceWall resets on every
//                       RECOVERY[/SIGNAL[ placement and on every resume-state settle, so normal ~2-min cadence never trips it.
//   • KILL-SWITCH     — loss-streak reached 5 (martingale ladder exhausted / wipe).
//   • RESUME DRIFT    — sidecar-vs-broker balance mismatch flagged by the bot.
//   • ASSET DISABLED / MAINTENANCE — an asset auto-dropped for stale feed (also un-sticks asset-locked recovery).
// Otherwise it heartbeats quietly and exits after MAX_MIN (relaunch alongside the next session).
const fs = require('fs');
const DIR = process.env.WATCH_DIR || 'D:/portable/repo/zgb-opti/iqoption/logs';
const LOG = process.env.WATCH_LOG || (DIR + '/autotrader.log');
const RS  = process.env.WATCH_RS  || (DIR + '/resume-state.json');
const POLL = 30000;
const STALL_MS = Number(process.env.STALL_MIN || 8) * 60000;
const MAX_MS   = Number(process.env.MAX_MIN   || 55) * 60000;
const start = Date.now();
let offset = fs.existsSync(LOG) ? fs.statSync(LOG).size : 0;   // tail only NEW lines from launch
let lastPlaceWall = start, hb = 0;
const safeStat = f => { try { return fs.statSync(f); } catch { return null; } };
const readRS = () => { try { return JSON.parse(fs.readFileSync(RS, 'utf8')); } catch { return null; } };
function tailNew() {
  const s = safeStat(LOG); if (!s) return [];
  if (s.size < offset) offset = 0;                 // log rotated
  if (s.size === offset) return [];
  const buf = Buffer.alloc(s.size - offset); const fd = fs.openSync(LOG, 'r');
  fs.readSync(fd, buf, 0, buf.length, offset); fs.closeSync(fd); offset = s.size;
  return buf.toString('utf8').split('\n').filter(Boolean);
}
function alert(kind, detail) {
  const rs = readRS();
  console.log(`\n=== ⚠️ RECOVERY-WATCH: ${kind} ===`);
  console.log(detail);
  if (rs) console.log(`state: streak ${rs.lossStreak}/5 · stake $${rs.stake} · bal $${rs.balance} · last ${rs.lastResult} ${rs.lastAsset||''} @ ${rs.ts}`);
  console.log(`(${((Date.now()-start)/60000).toFixed(1)} min into watch)`);
  process.exit(7);   // nonzero = attention
}
console.log(`recovery-watch armed · stall>${STALL_MS/60000}min · window ${MAX_MS/60000}min · log=${LOG}`);
(async () => {
  while (true) {
    for (const l of tailNew()) {
      if (/RECOVERY\[|SIGNAL \[/.test(l)) lastPlaceWall = Date.now();
      if (/RESUME DRIFT/.test(l)) alert('RESUME DRIFT', l.trim());
      if (/MAINTENANCE:/.test(l)) alert('MAINTENANCE (assets disabled)', l.trim());
      if (/ASSET DISABLED/.test(l)) alert('ASSET AUTO-DISABLED (stale feed)', l.trim());
    }
    const rs = readRS();
    const rsM = (safeStat(RS) || {}).mtimeMs || 0;
    const streak = (rs && rsM > start) ? rs.lossStreak : 0;   // ignore a stale sidecar from a prior session (not yet rewritten this watch) — avoids false stall on a fresh streak-0 restart
    const logM = (safeStat(LOG) || {}).mtimeMs || 0;
    const logAlive = Date.now() - logM < 240000;          // bot writing within 4 min = alive
    if (streak >= 5) alert('KILL-SWITCH / WIPE', `loss-streak reached ${streak} — ladder exhausted`);
    const baseline = Math.max(lastPlaceWall, rsM, start); // newest of: last placement, last settle, watch start
    if (streak >= 1 && logAlive && Date.now() - baseline > STALL_MS)
      alert('RECOVERY STALL', `in recovery (streak ${streak}) but no recovery trade placed or settled for ${((Date.now()-baseline)/60000).toFixed(1)} min — locked asset likely untradeable / fallback starved.`);
    if (++hb % 10 === 0) console.log(`[hb ${hb}] ${((Date.now()-start)/60000).toFixed(0)}min · streak ${streak} · logAlive ${logAlive} · sinceLastPlace ${((Date.now()-baseline)/60000).toFixed(1)}min`);
    if (Date.now() - start > MAX_MS) { console.log(`recovery-watch: ${MAX_MS/60000}-min window elapsed, no anomaly (streak ${streak}). relaunch to keep watching.`); process.exit(0); }
    await new Promise(r => setTimeout(r, POLL));
  }
})();
