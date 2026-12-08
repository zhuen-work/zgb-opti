// Compact table of the last N session reports.
// Usage:
//   node tools/recent.js              # last 10 sessions
//   node tools/recent.js 20           # last 20 sessions
//   node tools/recent.js --today      # only today's sessions (MYT) + day total
//   node tools/recent.js --date 2026-05-31  # specific MYT date + day total
const fs = require('fs');
const path = require('path');
const REPORTS_DIR = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\reports';

const args = process.argv.slice(2);
const todayOnly = args.includes('--today');
const dateIdx = args.indexOf('--date');
const explicitDate = dateIdx >= 0 ? args[dateIdx + 1] : null;
const N = (todayOnly || explicitDate) ? Infinity : Number(args.find(a => /^\d+$/.test(a)) || 10);

// MYT date helper (UTC+8 — Malaysia, no DST)
const mytDate = (iso) => {
  const d = new Date(iso);
  const t = new Date(d.getTime() + 8 * 3600 * 1000);
  return t.toISOString().slice(0, 10);
};
const today = mytDate(new Date().toISOString());

let files;
try { files = fs.readdirSync(REPORTS_DIR).filter(f => f.startsWith('session-') && f.endsWith('.json')); }
catch (e) { console.log('no reports dir found'); process.exit(0); }

let reports = files.map(f => {
  try { return JSON.parse(fs.readFileSync(path.join(REPORTS_DIR, f), 'utf8')); } catch { return null; }
}).filter(Boolean).sort((a, b) => new Date(b.stoppedAt) - new Date(a.stoppedAt));

const filterDate = explicitDate || (todayOnly ? today : null);
if (filterDate) reports = reports.filter(r => r.stoppedAt && mytDate(r.stoppedAt) === filterDate);
reports = reports.slice(0, N);

if (!reports.length) {
  console.log(filterDate ? `no sessions on ${filterDate} (MYT)` : 'no session reports');
  process.exit(0);
}

const header = filterDate ? `sessions on ${filterDate} (MYT) — ${reports.length} session${reports.length>1?'s':''}` : `last ${reports.length} session${reports.length>1?'s':''} (newest first)`;
console.log(header + ':');
console.log('');
console.log('  date         time     acct mode inv dur(min) trd W/L     wr      net     start  →  end       reason');
reports.forEach(r => {
  const dt = new Date(r.stoppedAt);
  const d = dt.toISOString().slice(0, 10);
  const t = dt.toISOString().slice(11, 19);
  const reason = (r.reason || '').slice(0, 40);
  console.log(`  ${d} ${t}  ${(r.account||'?').padEnd(4)} ${(r.mode||'?').padEnd(3)}  ${r.invert?'1':'0'}     ${String(r.durationMin||0).padStart(5)}    ${String(r.trades||0).padStart(2)} ${String(r.W||0)}/${String(r.L||0)}    ${(r.winrate||'?').padEnd(6)} ${(r.netPnl>=0?'+':'')+'$'+(r.netPnl||0).toFixed(2).padStart(5)} $${(r.startBalance||0).toFixed(2)} → $${(r.endBalance||0).toFixed(2)}  ${reason}`);
});

// Day total — only meaningful when filtering by date
if (filterDate) {
  const totalNet = reports.reduce((s, r) => s + (r.netPnl || 0), 0);
  const totalTrades = reports.reduce((s, r) => s + (r.trades || 0), 0);
  const totalW = reports.reduce((s, r) => s + (r.W || 0), 0);
  const totalL = reports.reduce((s, r) => s + (r.L || 0), 0);
  const dayWR = (totalW + totalL) ? (totalW / (totalW + totalL) * 100).toFixed(1) + '%' : 'n/a';
  // First session's start vs last session's end (sessions are sorted newest-first; reverse for chrono)
  const chrono = reports.slice().reverse();
  const dayStart = chrono[0].startBalance, dayEnd = chrono[chrono.length - 1].endBalance;
  const dayGrowth = dayStart ? ((dayEnd - dayStart) / dayStart * 100).toFixed(2) + '%' : 'n/a';
  console.log('');
  console.log(`day total: ${totalNet>=0?'+':''}$${totalNet.toFixed(2)} (${dayGrowth})  ·  ${totalTrades} trades (W:${totalW} L:${totalL})  ·  ${dayWR} winrate  ·  $${(dayStart||0).toFixed(2)} → $${(dayEnd||0).toFixed(2)}`);
}
