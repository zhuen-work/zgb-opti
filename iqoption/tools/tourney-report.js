// TOURNAMENT REPORT — 2026-07-11 (user: "treat it like a tournament, log bot1/bot2 stats to md then html").
// Reads each bot's isolated logs-<sub>/live-status.json, writes tournament.md, then a styled tournament.html.
// Run on a loop to keep the scoreboard fresh. Usage: node tourney-report.js
const fs = require('fs'), path = require('path');
const IQ = path.join(__dirname, '..');
const OUT_MD = path.join(IQ, 'tournament.md'), OUT_HTML = path.join(IQ, 'tournament.html');
// instances: { key, sub → logs dir, label }. Read from logs/tournament-bots.json if present (lets a tourney define
// any number of bots without editing this file); else default to the running 2-bot lineup.
const BOTS = (() => {
  try { const c = JSON.parse(fs.readFileSync(path.join(IQ, 'logs', 'tournament-bots.json'), 'utf8')); if (Array.isArray(c) && c.length) return c; } catch (_) {}
  return [
    { key: 'bot1', sub: 't1', label: 'Bot 1 — seq1 (follow-base, recovery alternates 1/3/5)' },
    { key: 'bot2', sub: 't2', label: 'Bot 2 — seq0 (pure follow)' },
  ];
})();
const now = () => new Date(Date.now() + 8 * 3600 * 1000).toISOString().slice(11, 19) + ' MYT';
const MILESTONES = [110, 120, 130, 140, 150];   // $10 steps to target

function read(sub) {
  try { return JSON.parse(fs.readFileSync(path.join(IQ, `logs-${sub}`, 'live-status.json'), 'utf8')); }
  catch (_) { return null; }
}
// session start (READY push time) + crossing trade-number per milestone + total trades + latest resolve ts.
// used to INTERPOLATE an approximate time for milestones crossed before timing was added (marked ~).
function logInfo(sub) {
  const dir = path.join(IQ, `logs-${sub}`);
  let start = 0; try { start = Number(fs.readFileSync(path.join(dir, 'last-ready.ts'), 'utf8').trim()); } catch (_) {}
  if (!start) { try { start = fs.statSync(path.join(dir, 'autotrader.log')).birthtimeMs; } catch (_) {} }
  let curTs = start; try { curTs = Date.parse(JSON.parse(fs.readFileSync(path.join(dir, 'live-status.json'), 'utf8')).ts) || start; } catch (_) {}
  const cross = {}; let n = 0, total = 0;
  try {
    const lines = fs.readFileSync(path.join(dir, 'autotrader.log'), 'utf8').match(/RESULT (WIN|LOSS|TIE)[^\n]*/g) || [];
    total = lines.length;
    for (const ln of lines) { n++; const m = ln.match(/bal \$([0-9.]+)/); if (!m) continue; const b = +m[1]; for (const M of MILESTONES) if (b >= M && !cross[M]) cross[M] = n; }
  } catch (_) {}
  return { start, curTs, cross, total };
}
// CUMULATIVE stats across the whole tournament — reads the current log AND any archived pre-resume logs, so a
// crash + resume doesn't reset trades / win-rate / max-streaks / peak. TIE leaves streaks unbroken.
function cumStats(sub) {
  const dir = path.join(IQ, `logs-${sub}`);
  let text = '';
  // read pre-resume archives first (oldest → newest), then the live log, so the W/L sequence is chronological
  let archives = []; try { archives = fs.readdirSync(dir).filter(f => f.startsWith('autotrader.log.pre-resume')).sort(); } catch (_) {}
  for (const f of [...archives, 'autotrader.log']) { try { text += fs.readFileSync(path.join(dir, f), 'utf8') + '\n'; } catch (_) {} }
  let W = 0, L = 0, maxW = 0, maxL = 0, w = 0, peak = 0;
  for (const m of text.matchAll(/RESULT (WIN|LOSS|TIE) [^\n]*bal \$([0-9.]+)/g)) {
    const bal = +m[2]; if (bal > peak) peak = bal;
    if (m[1] === 'WIN') { W++; w++; if (w > maxW) maxW = w; }
    else if (m[1] === 'LOSS') { L++; w = 0; }
  }
  // maxL from the bot's OWN ladder counter ("streak N/6"), never by counting consecutive LOSS lines: a relaunch
  // (self-heal/resume) restarts the ladder at rung 0, so line-counting glues separate runs into a phantom streak
  // (produced an impossible "maxL 8" under L6 — 6 in a row wipes). Fixed 2026-07-14.
  for (const m of text.matchAll(/RESULT LOSS[^\n]*?streak (\d+)\/\d+/g)) { const n = +m[1]; if (n > maxL) maxL = n; }
  return { W, L, trades: W + L, wr: (W + L) ? W / (W + L) : null, maxW, maxL, peak };
}
function stat(s) {
  if (!s) return { status: 'WAITING', bal: 100, net: 0, W: 0, L: 0, wr: null, streak: 0, trades: 0, wins: 0, peak: 100, next: 0, last: null, target: 150 };
  const bal = s.balance, target = s.target || 150;
  const W = s.session?.W || 0, L = s.session?.L || 0, n = W + L;
  const status = bal <= 0.5 ? 'WIPED' : bal >= target ? 'WON' : 'LIVE';
  const peak = s.peakBalance || bal;
  return { tsMs: s.ts ? Date.parse(s.ts) : null, startBal: s.startBalance || 100, status, bal, net: bal - 100, W, L, wr: n ? W / n : null, streak: s.lossStreak || 0,
    maxStreak: s.maxLossStreak || 6, trades: n, wins: s.wins || 0, peak,
    next: s.nextStake || 0, last: s.last || null, target, mode: s.mode || 'L6',
    milestones: MILESTONES.map(m => ({ m, hit: peak >= m })) };
}
const rows = BOTS.map(b => {
  const cs = cumStats(b.sub);
  const s = { ...stat(read(b.sub)), W: cs.W, L: cs.L, trades: cs.trades, wr: cs.wr, maxW: cs.maxW, maxL: cs.maxL, peak: cs.peak };
  s.milestones = MILESTONES.map(m => ({ m, hit: cs.peak >= m }));   // hit-detection off the cumulative peak (survives resume)
  return { ...b, s };
});

// ---- persisted state + milestone timing (start = earliest bot-log creation; record each crossing's timestamp) ----
const STATE = path.join(IQ, 'logs', 'tournament-state.json');
let prev = {}; try { prev = JSON.parse(fs.readFileSync(STATE, 'utf8')); } catch (_) {}
let startTs = prev.startTs;
if (!startTs) startTs = Math.min(...BOTS.map(b => { try { return fs.statSync(path.join(IQ, `logs-${b.sub}`, 'autotrader.log')).birthtimeMs; } catch (_) { return Date.now(); } }));
const times = prev.times || {};   // { sub: { milestone: crossingTs } }
const NOW = Date.now();
const fmtDur = ms => { if (ms == null) return ''; const s = Math.round(ms / 1000); return s < 60 ? `${s}s` : s < 3600 ? `${Math.floor(s / 60)}m${String(s % 60).padStart(2, '0')}s` : `${Math.floor(s / 3600)}h${String(Math.floor(s % 3600 / 60)).padStart(2, '0')}m`; };
const fmtClock = ms => ms ? new Date(ms + 8 * 3600 * 1000).toISOString().slice(11, 16) : '';   // HH:MM MYT
const seeded = !!prev.times;   // has milestone timing been initialised? (false on the first run after adding the feature)
for (const r of rows) {
  const info = logInfo(r.sub);
  times[r.sub] = times[r.sub] || {};
  for (const x of r.s.milestones) if (x.hit && times[r.sub][x.m] === undefined) times[r.sub][x.m] = seeded ? (r.s.tsMs || NOW) : 0;   // stamp future crossings with the bot's real resolve time; 0 = pre-existing
  const span = Math.max(1, info.curTs - info.start);
  r.s.milestones = r.s.milestones.map(x => {
    if (!x.hit) return { ...x, atMs: null, t: null, est: false };
    const real = times[r.sub][x.m];
    if (real) return { ...x, atMs: real, t: Math.max(0, real - startTs), est: false };                    // exact (bot resolve time); anchor to ORIGINAL tournament start (survives resume)
    if (info.cross[x.m] && info.total && r.s.startBal < x.m) return { ...x, atMs: null, t: Math.round(span * info.cross[x.m] / info.total), est: true };  // interpolate only if the bot started BELOW this milestone this session (else it was crossed in a prior/resumed session)
    return { ...x, atMs: null, t: null, est: false };
  });
}
// leader: WON > higher balance; WIPED ranks last
const rank = r => r.s.status === 'WON' ? 1e9 : r.s.status === 'WIPED' ? -1 : r.s.bal;
const leader = rows.slice().sort((a, b) => rank(b) - rank(a))[0];
const anyDone = rows.some(r => r.s.status === 'WON' || r.s.status === 'WIPED');

// ---- markdown ----
const pct = x => (x >= 0 ? '+' : '') + x.toFixed(2) + '%';
const mfmt = x => !x.hit ? `⬜${x.m}` : x.atMs ? `✅${x.m} @${fmtClock(x.atMs)} (${fmtDur(x.t)})` : x.est ? `✅${x.m} ~${fmtDur(x.t)} (est)` : `✅${x.m}`;
const md = [
  `# 🏆 Bot Tournament — race to $150`, ``,
  `_Updated ${now()} · L6 · no-kill · paper · RF3 · target $150_`, ``,
  `| Stat | ${rows[0].label} | ${rows[1].label} |`,
  `|---|---|---|`,
  `| Status | ${rows[0].s.status} | ${rows[1].s.status} |`,
  `| Balance | $${rows[0].s.bal.toFixed(2)} | $${rows[1].s.bal.toFixed(2)} |`,
  `| Net | ${pct(rows[0].s.net)} | ${pct(rows[1].s.net)} |`,
  `| Peak | $${rows[0].s.peak.toFixed(2)} | $${rows[1].s.peak.toFixed(2)} |`,
  `| Trades (W/L) | ${rows[0].s.trades} (${rows[0].s.W}W/${rows[0].s.L}L) | ${rows[1].s.trades} (${rows[1].s.W}W/${rows[1].s.L}L) |`,
  `| Win rate | ${rows[0].s.wr != null ? (100 * rows[0].s.wr).toFixed(1) + '%' : '—'} | ${rows[1].s.wr != null ? (100 * rows[1].s.wr).toFixed(1) + '%' : '—'} |`,
  `| Loss streak (cur) | ${rows[0].s.streak}/${rows[0].s.maxStreak} | ${rows[1].s.streak}/${rows[1].s.maxStreak} |`,
  `| Max win streak | ${rows[0].s.maxW} | ${rows[1].s.maxW} |`,
  `| Max loss streak | ${rows[0].s.maxL} | ${rows[1].s.maxL} |`,
  `| Next stake | $${rows[0].s.next.toFixed(2)} | $${rows[1].s.next.toFixed(2)} |`,
  `| Milestones | ${rows[0].s.milestones.map(mfmt).join(' · ')} | ${rows[1].s.milestones.map(mfmt).join(' · ')} |`,
  ``, `**Leader: ${leader.s.status === 'WIPED' && rows.every(r=>r.s.status==='WIPED') ? 'both wiped' : leader.label.split(' — ')[0]}** (${leader.s.status === 'WON' ? 'reached target' : '$' + leader.s.bal.toFixed(2)})`, ``,
  `Created by Zee`,
].join('\n');
fs.writeFileSync(OUT_MD, md);

// ---- html (styled from the same data) ----
function card(r, isLeader) {
  const s = r.s;
  const col = s.status === 'WON' ? '#22c55e' : s.status === 'WIPED' ? '#ef4444' : s.status === 'LIVE' ? '#e5b567' : '#64748b';
  const prog = Math.max(0, Math.min(100, 100 * (s.bal - 100) / (s.target - 100)));
  const [name, sub] = r.label.split(' — ');
  return `<div class="card ${isLeader && !anyDone ? 'lead' : ''}" style="--accent:${col}">
    <div class="crown">${isLeader && s.status === 'WON' ? '🏆' : isLeader && !anyDone ? '▲ leading' : ''}</div>
    <div class="name">${name}</div><div class="sub">${sub}</div>
    <div class="bal">$${s.bal.toFixed(2)}</div>
    <div class="net" style="color:${s.net >= 0 ? '#22c55e' : '#ef4444'}">${pct(s.net)}</div>
    <div class="bar"><div class="fill" style="width:${prog}%;background:${col}"></div></div>
    <div class="badge" style="background:${col}22;color:${col};border-color:${col}55">${s.status}</div>
    <div class="mlabel">TIME TO MILESTONE</div>
    <div class="miles">${s.milestones.map(x => `<span class="mile ${x.hit ? 'on' : ''}" ${x.atMs ? `title="hit at ${fmtClock(x.atMs)} MYT"` : x.est ? `title="estimate (crossed before timing was added)"` : ''}>$${x.m}${x.hit ? `<em class="${x.est ? 'est' : ''}">${x.t != null ? (x.est ? '~' : '') + fmtDur(x.t) : '—'}</em>` : ''}</span>`).join('')}</div>
    <table class="stats">
      <tr><td>Trades</td><td>${s.trades} · ${s.W}W / ${s.L}L</td></tr>
      <tr><td>Win rate</td><td>${s.wr != null ? (100 * s.wr).toFixed(1) + '%' : '—'}</td></tr>
      <tr><td>Loss streak (cur)</td><td>${s.streak} / ${s.maxStreak}</td></tr>
      <tr><td>Max win streak</td><td style="color:#22c55e">${s.maxW}</td></tr>
      <tr><td>Max loss streak</td><td style="color:#ef4444">${s.maxL}</td></tr>
      <tr><td>Next stake</td><td>$${s.next.toFixed(2)}</td></tr>
      <tr><td>Peak</td><td>$${s.peak.toFixed(2)}</td></tr>
      <tr><td>Last</td><td>${s.last ? `${s.last.kind} ${s.last.asset} ${s.last.dir}` : '—'}</td></tr>
    </table>
  </div>`;
}
const html = `<!doctype html><html><head><meta charset="utf-8"><meta http-equiv="refresh" content="300">
<title>Bot Tournament → $150</title><style>
*{box-sizing:border-box;margin:0;padding:0}body{background:#0a0e14;color:#cbd5e1;font:15px/1.55 ui-monospace,'SF Mono',Menlo,monospace;padding:32px;min-height:100vh}
h1{font-size:26px;font-weight:700;letter-spacing:.02em;color:#f1f5f9;margin-bottom:5px}h1 .t{color:#e5b567}
.meta{color:#64748b;font-size:13px;margin-bottom:26px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:24px;max-width:960px}
.card{background:#111826;border:1px solid #1e293b;border-radius:14px;padding:26px;position:relative;transition:.3s}
.card.lead{border-color:var(--accent);box-shadow:0 0 0 1px var(--accent),0 8px 30px -10px var(--accent)}
.crown{position:absolute;top:18px;right:20px;font-size:13px;color:var(--accent);font-weight:600}
.name{font-size:19px;font-weight:700;color:#f1f5f9}.sub{font-size:13px;color:#64748b;margin-bottom:18px}
.bal{font-size:44px;font-weight:800;color:#f8fafc;letter-spacing:-.02em}.net{font-size:17px;font-weight:600;margin-bottom:14px}
.bar{height:7px;background:#1e293b;border-radius:99px;overflow:hidden;margin-bottom:14px}.fill{height:100%;border-radius:99px;transition:width .5s}
.badge{display:inline-block;font-size:12px;font-weight:700;letter-spacing:.08em;padding:4px 12px;border-radius:99px;border:1px solid;margin-bottom:18px}
.mlabel{font-size:11px;letter-spacing:.1em;color:#64748b;font-weight:700;margin-bottom:8px}
.miles{display:flex;gap:6px;margin-bottom:18px}.mile{flex:1;text-align:center;font-size:13px;font-weight:600;padding:7px 2px;border-radius:7px;background:#1e293b;color:#64748b;border:1px solid #1e293b;line-height:1.4}.mile.on{background:#22c55e22;color:#22c55e;border-color:#22c55e55}.mile em{display:block;font-style:normal;font-size:12px;opacity:1;font-weight:700;margin-top:3px}.mile em.est{opacity:.7;font-weight:600}
.stats{width:100%;border-collapse:collapse;font-size:14px}.stats td{padding:7px 0;border-top:1px solid #1e293b}.stats td:first-child{color:#64748b}.stats td:last-child{text-align:right;color:#e2e8f0;font-weight:600}
.foot{margin-top:24px;color:#475569;font-size:12px}
</style></head><body>
<h1>🏆 Bot Tournament <span class="t">→ $150</span></h1>
<div class="meta">RF3 · L6 · no-kill · paper · updated ${now()} · auto-refresh 5 min</div>
<div class="grid">${rows.map(r => card(r, r === leader)).join('')}</div>
<div class="foot">seq1 = base follows, recovery rungs alternate flip/follow {1,3,5} · seq0 = pure follow · Created by Zee</div>
</body></html>`;
fs.writeFileSync(OUT_HTML, html);

// ---- event detection: print to stdout ONLY on a NEW milestone or a status change (so a Monitor stays quiet otherwise) ----
const events = [];
for (const r of rows) {
  const p = (prev.bots && prev.bots[r.key]) || { hit: [], status: 'WAITING' };
  for (const x of r.s.milestones) if (x.hit && !p.hit.includes(x.m) && x.atMs && !x.est) events.push(`🎯 ${r.label.split(' — ')[0]} hit $${x.m} @${fmtClock(x.atMs)} MYT (in ${fmtDur(x.t)} · bal $${r.s.bal.toFixed(2)}, ${r.s.trades}t ${r.s.W}W/${r.s.L}L)`);
  if (r.s.status !== p.status && (r.s.status === 'WON' || r.s.status === 'WIPED'))
    events.push(`${r.s.status === 'WON' ? '🏆' : '💀'} ${r.label.split(' — ')[0]} ${r.s.status} — bal $${r.s.bal.toFixed(2)} (${r.s.trades} trades, ${r.s.W}W/${r.s.L}L)`);
}
const bots = {}; for (const r of rows) bots[r.key] = { hit: r.s.milestones.filter(x => x.hit).map(x => x.m), status: r.s.status };
try { fs.writeFileSync(STATE, JSON.stringify({ startTs, times, bots })); } catch (_) {}
for (const e of events) console.log(e);
