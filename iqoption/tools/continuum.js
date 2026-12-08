// Continuum view: aggregate all session reports into rolling cumulative stats.
// Splits by account (live vs demo) since they're effectively separate balances.
const fs = require('fs');
const path = require('path');
const REPORTS_DIR = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\reports';

let files;
try { files = fs.readdirSync(REPORTS_DIR).filter(f => f.startsWith('session-') && f.endsWith('.json')); }
catch (e) { console.log('no reports dir found'); process.exit(0); }

const reports = files.map(f => {
  try { return JSON.parse(fs.readFileSync(path.join(REPORTS_DIR, f), 'utf8')); } catch { return null; }
}).filter(Boolean).sort((a,b) => new Date(a.stoppedAt) - new Date(b.stoppedAt));

if (!reports.length) { console.log('no session reports'); process.exit(0); }

const byAccount = {};
for (const r of reports) { (byAccount[r.account] = byAccount[r.account] || []).push(r); }

for (const account of Object.keys(byAccount).sort()) {
  const list = byAccount[account];
  const totalNet = list.reduce((s, r) => s + (r.netPnl || 0), 0);
  const totalTrades = list.reduce((s, r) => s + (r.trades || 0), 0);
  const totalW = list.reduce((s, r) => s + (r.W || 0), 0);
  const totalL = list.reduce((s, r) => s + (r.L || 0), 0);
  const overallWR = (totalW + totalL) ? (totalW / (totalW + totalL) * 100).toFixed(1) + '%' : 'n/a';
  const first = list[0], last = list[list.length - 1];
  console.log('');
  console.log(`========== ${account.toUpperCase()} (${list.length} session${list.length>1?'s':''}) ==========`);
  console.log(`first session start: $${(first.startBalance||0).toFixed(2)}   last session end: $${(last.endBalance||0).toFixed(2)}`);
  console.log(`net P&L: ${totalNet>=0?'+':''}$${totalNet.toFixed(2)}  ·  total trades: ${totalTrades} (W:${totalW} L:${totalL})  ·  overall winrate: ${overallWR}`);
  console.log('');
  console.log('  #   date         time     mode invert dur(min) trd W/L     wr      net      start  →  end    DD%');
  list.forEach((r, i) => {
    const dt = new Date(r.stoppedAt);
    const d = dt.toISOString().slice(0, 10);
    const t = dt.toISOString().slice(11, 19);
    console.log(`  ${String(i+1).padStart(2)}  ${d} ${t}  ${(r.mode||'?').padEnd(3)}  ${r.invert?'1':'0'}      ${String(r.durationMin||0).padStart(5)}    ${String(r.trades||0).padStart(2)} ${String(r.W||0)}/${String(r.L||0)}    ${(r.winrate||'?').padEnd(6)} ${(r.netPnl>=0?'+':'')+'$'+(r.netPnl||0).toFixed(2).padStart(6)} $${(r.startBalance||0).toFixed(2)} → $${(r.endBalance||0).toFixed(2)}  ${(r.peakDdPct||0).toFixed(1)}%`);
  });
}

// All-account aggregate
const all = reports;
const allNet = all.reduce((s, r) => s + (r.netPnl || 0), 0);
const allW = all.reduce((s, r) => s + (r.W || 0), 0);
const allL = all.reduce((s, r) => s + (r.L || 0), 0);
const allWR = (allW + allL) ? (allW / (allW + allL) * 100).toFixed(1) + '%' : 'n/a';
console.log('');
console.log(`========== ALL ACCOUNTS (${all.length} sessions) ==========`);
console.log(`net P&L across all: ${allNet>=0?'+':''}$${allNet.toFixed(2)}  ·  W:${allW} L:${allL}  ·  overall winrate: ${allWR}`);

// Per-asset cumulative readout (from asset-stats.json — merged across accounts).
// Useful for chart-selection decisions: which assets carry actual edge over many sessions.
const STATS_FILE = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\asset-stats.json';
try {
  const stats = JSON.parse(fs.readFileSync(STATS_FILE, 'utf8'));
  const rows = Object.entries(stats).map(([asset, s]) => {
    const W = s.W || 0, L = s.L || 0, T = s.T || 0;
    const n = W + L;
    const wr = n ? (W / n * 100) : 0;
    return { asset, W, L, T, n, wr, pnl: s.pnl || 0, trades: s.trades || (W + L + T) };
  });
  if (rows.length) {
    // Order by lifetime trade count desc, then winrate desc — surfaces the highest-confidence edges first.
    rows.sort((a, b) => (b.trades - a.trades) || (b.wr - a.wr));
    console.log('');
    console.log('========== PER-ASSET (cumulative across all sessions/accounts) ==========');
    console.log('  asset           W   L   T  trades   wr     pnl       edge');
    for (const r of rows) {
      // Edge marker: ✓ if winrate beats binary breakeven (52.9% at 89% payout); ✗ if below; · if undersized
      const edge = r.n < 10 ? ' · ' : (r.wr >= 52.9 ? ' ✓ ' : ' ✗ ');
      const wrStr = r.n ? (r.wr.toFixed(1) + '%') : '  n/a';
      console.log(`  ${r.asset.padEnd(14)} ${String(r.W).padStart(3)} ${String(r.L).padStart(3)} ${String(r.T).padStart(3)}    ${String(r.trades).padStart(4)}  ${wrStr.padStart(6)}  ${(r.pnl>=0?'+':'')+'$'+r.pnl.toFixed(2).padStart(6)}  ${edge}`);
    }
    console.log('  legend: ✓ wr >= 52.9% (binary breakeven @ 89% payout)  ·  ✗ wr below breakeven  ·  · sample too small (n<10)');
  }
} catch (e) { /* asset-stats.json may not exist yet */ }
