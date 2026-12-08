// Trading-desk dashboard for the iqoption autotrader — full redesign 2026-07-08 ("professional trading firm" brief).
//   Reads: logs/live-status.json (per-settle snapshot), logs/resume-state.json, logs/system-stats.json,
//          logs/asset-stats.json, logs/asset-snapshot.json, logs/prev-candle-log.jsonl, logs/roster-blitz.json,
//          tail of logs/autotrader.log (critical events only — trades come from the blotter, not raw log text)
//   Serves one HTML page on localhost:8080, auto-refresh 5s. Signature element: the martingale RISK LADDER gauge.
//
// Usage:  node tools/dashboard.js   (or run.ps1 -Dashboard)
const http = require('http');
const fs = require('fs');
const path = require('path');

const LOGS = process.env.IQOPTION_LOGS_DIR || path.join(__dirname, '..', 'logs');
const PORT = Number(process.env.DASH_PORT || 8080);
const TARGET = Number(process.env.TARGET_BAL || 0);

const safeRead = (p, fallback = null) => { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (_) { return fallback; } };
const tailLog = (n = 160) => {
  try {
    const lines = fs.readFileSync(path.join(LOGS, 'autotrader.log'), 'utf8').split('\n');
    return lines.slice(-n).filter(l => l && !/^\[resub\]|\[resub-cycle\]|\[hb\]/.test(l));
  } catch (_) { return []; }
};
const readTrades = (n = 400) => {
  try {
    return fs.readFileSync(path.join(LOGS, 'prev-candle-log.jsonl'), 'utf8').trim().split('\n').slice(-n)
      .map(l => { try { return JSON.parse(l); } catch (_) { return null; } }).filter(Boolean);
  } catch (_) { return []; }
};

const getState = () => {
  const sidecar = safeRead(path.join(LOGS, 'resume-state.json'), {});
  const live = safeRead(path.join(LOGS, 'live-status.json'), null);
  const stats = safeRead(path.join(LOGS, 'system-stats.json'), { W: 0, L: 0, T: 0, byDir: { HIGHER: {W:0,L:0}, LOWER: {W:0,L:0} } });
  const snapshot = safeRead(path.join(LOGS, 'asset-snapshot.json'), { ts: null, assets: {} });
  const roster = safeRead(path.join(LOGS, 'roster-blitz.json'), {}) || {};
  const trades = readTrades();
  const now = Date.now();

  // blotter: last 18 settled trades, newest first
  const blotter = trades.slice(-18).reverse().map(t => ({
    ts: t.ts, asset: t.asset, dir: t.dir, result: t.result, stake: t.stake, pnl: t.pnl, rung: t.streak,
  }));

  // equity curve: last 6h, balance reconstructed backwards from current balance
  const bal = (live && live.balance) != null ? live.balance : (sidecar.balance || 0);
  const cutoff6 = now - 6 * 3600e3;
  const recent = trades.filter(t => Date.parse(t.ts) >= cutoff6);
  const equity = [];
  { let b = bal;
    for (let i = recent.length - 1; i >= 0; i--) { equity.unshift({ t: Date.parse(recent[i].ts), bal: Number(b.toFixed(2)) }); b -= (recent[i].pnl || 0); }
    equity.push({ t: now, bal: Number(bal.toFixed(2)) }); }

  // pace + ETA: trailing 2h pnl/min
  let pace = null;
  { const cutoff = now - 120 * 60000;
    const w = trades.filter(t => Date.parse(t.ts) >= cutoff);
    if (w.length >= 5) {
      // active minutes: cap inter-trade gaps at 10 min so downtime doesn't dilute the rate (2026-07-08 fix)
      let spanMin = 0;
      for (let i = 1; i < w.length; i++) spanMin += Math.min((Date.parse(w[i].ts) - Date.parse(w[i-1].ts)) / 60000, 10);
      spanMin += Math.min((now - Date.parse(w[w.length-1].ts)) / 60000, 10);
      const pnl = w.reduce((s, x) => s + (x.pnl || 0), 0);
      if (spanMin > 10) pace = { pnlPerMin: pnl / spanMin, windowMin: Math.round(spanMin), n: w.length };
    } }

  // martingale ladder: rung stakes from live nextStake + mode
  let ladder = null;
  if (live && live.nextStake) {
    const mult = live.mode === 'L7' ? 2.155 : 2.1525;
    const maxLS = live.maxLossStreak || 6;
    const base = live.lossStreak > 0 ? live.nextStake / Math.pow(mult, live.lossStreak) : live.nextStake;
    const rungs = [];
    for (let k = 0; k < maxLS; k++) rungs.push(Number((base * Math.pow(mult, k)).toFixed(2)));
    ladder = { rungs, at: live.lossStreak, mode: live.mode, allInIdx: maxLS - 1 };
  }

  if (live && live.ml && Array.isArray(live.ml.coldAssets)) live.ml.coldNames = live.ml.coldAssets.map(id => roster[id] || ('#' + id));

  // critical system events only (trades live in the blotter)
  const events = [];
  for (const l of tailLog()) {
    if (l.includes('ML-REVERSAL')) events.push({ type: 'FLIP', text: l });
    else if (l.startsWith('🚨') || l.includes('GUARDRAIL') || l.includes('PLACE-FAIL') || l.includes('DRIFT')) events.push({ type: 'ALERT', text: l });
    else if (l.includes('SESSION END') || l.includes('LOSS-STREAK-PAUSE') || l.includes('TARGET_BAL')) events.push({ type: 'HALT', text: l });
    else if (l.startsWith('⚡ READY')) events.push({ type: 'BOOT', text: l });
  }

  return {
    sidecar, live, stats, snapshot, blotter, equity, pace, ladder,
    target: (live && live.target) || TARGET || null,
    events: events.slice(-8).reverse(),
    serverTime: new Date().toISOString(),
  };
};

const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ZGB DESK · RUN-FOLLOW</title>
<style>
  :root {
    color-scheme: dark;
    --bg: #05070a; --panel: #0c1016; --edge: #1a2230; --rule: #141b26;
    --ink: #dbe4ee; --dim: #5d6b7e; --faint: #38445a;
    --amber: #f0b429; --up: #26d07c; --down: #f2555a; --info: #4d8dd6;
  }
  * { box-sizing: border-box; margin: 0; }
  body { background: var(--bg); color: var(--ink); font-family: "IBM Plex Mono", "Cascadia Code", Consolas, monospace; font-size: 12px; padding: 0 14px 14px; }
  .sans { font-family: Inter, "Segoe UI", system-ui, sans-serif; }
  .num { font-variant-numeric: tabular-nums; }
  .up { color: var(--up); } .down { color: var(--down); } .amber { color: var(--amber); } .dim { color: var(--dim); } .info { color: var(--info); }

  /* command bar */
  .cmdbar { display: flex; align-items: center; gap: 18px; padding: 10px 2px; border-bottom: 1px solid var(--edge); margin-bottom: 12px; }
  .led { width: 7px; height: 7px; border-radius: 50%; background: var(--up); box-shadow: 0 0 8px var(--up); animation: pulse 2s infinite; }
  .led.stale { background: var(--down); box-shadow: 0 0 8px var(--down); }
  .deskname { font-weight: 700; letter-spacing: 2px; font-size: 12px; }
  .cmditem { font-size: 10px; color: var(--dim); letter-spacing: 1px; text-transform: uppercase; }
  .cmditem b { color: var(--ink); font-weight: 600; }
  .clock { margin-left: auto; font-size: 12px; color: var(--amber); letter-spacing: 1px; }
  @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.35; } }

  .microlabel { font-family: Inter, "Segoe UI", system-ui, sans-serif; font-size: 9px; letter-spacing: 1.6px; text-transform: uppercase; color: var(--dim); margin-bottom: 4px; }
  .panel { background: var(--panel); border: 1px solid var(--edge); padding: 12px 14px; }
  .panel + .panel { border-left: 0; }

  /* hero: equity | ladder | gate */
  .hero { display: grid; grid-template-columns: 1.6fr 0.9fr 1.1fr; margin-bottom: 12px; }
  .bal { font-size: 46px; font-weight: 600; line-height: 1; letter-spacing: -1px; }
  .bal small { font-size: 16px; color: var(--dim); font-weight: 400; }
  .kv { display: flex; gap: 22px; margin-top: 12px; flex-wrap: wrap; }
  .kv .v { font-size: 15px; font-weight: 600; margin-top: 2px; }
  .rail { height: 6px; background: var(--rule); margin-top: 14px; position: relative; }
  .rail-fill { position: absolute; inset: 0 auto 0 0; background: var(--up); }
  .rail-tick { position: absolute; top: -3px; bottom: -3px; width: 1px; background: var(--amber); }
  .railmeta { display: flex; justify-content: space-between; font-size: 10px; color: var(--dim); margin-top: 5px; }

  /* risk ladder — signature */
  .ladder { display: flex; flex-direction: column-reverse; gap: 3px; margin-top: 6px; }
  .rung { display: flex; align-items: center; gap: 8px; padding: 4px 8px; border: 1px solid var(--rule); font-size: 11px; color: var(--dim); position: relative; }
  .rung .rid { width: 18px; color: var(--faint); font-size: 9px; }
  .rung .rstake { margin-left: auto; font-weight: 600; color: var(--ink); }
  .rung.burnt { border-color: #56262b; background: rgba(242,85,90,0.08); color: #d9848a; }
  .rung.burnt .rstake { color: var(--down); }
  .rung.hot { border-color: var(--down); background: rgba(242,85,90,0.16); animation: pulse 1.4s infinite; }
  .rung.hot .rstake, .rung.hot .rid { color: var(--down); font-weight: 700; }
  .rung.allin .rid::after { content: " ALL-IN"; color: var(--down); letter-spacing: 1px; }
  .laddermeta { font-size: 10px; color: var(--dim); margin-top: 8px; }

  /* ml gate */
  .gate-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px 16px; margin-top: 6px; }
  .gate-grid .v { font-size: 15px; font-weight: 600; margin-top: 2px; }
  .chip { display: inline-block; padding: 1px 7px; border: 1px solid #56262b; color: #d9848a; font-size: 10px; margin: 2px 4px 0 0; }
  .flip-armed { color: var(--down); animation: pulse 1s infinite; }

  /* equity strip */
  .curve { margin-bottom: 12px; }
  canvas { display: block; width: 100%; height: 74px; }

  /* board + blotter */
  .cols { display: grid; grid-template-columns: 1.35fr 1fr; gap: 12px; align-items: start; }
  table { width: 100%; border-collapse: collapse; }
  th { font-family: Inter, system-ui, sans-serif; text-align: left; font-size: 9px; letter-spacing: 1.4px; text-transform: uppercase; color: var(--dim); font-weight: 600; padding: 4px 8px; border-bottom: 1px solid var(--edge); }
  td { padding: 4px 8px; border-bottom: 1px solid var(--rule); font-size: 11.5px; white-space: nowrap; }
  tr:hover td { background: rgba(77,141,214,0.05); }
  td.r, th.r { text-align: right; }
  .tick-up { color: var(--up); } .tick-dn { color: var(--down); }
  .board-cold td { opacity: 0.35; }
  .badge { font-size: 9px; padding: 0 5px; border: 1px solid var(--edge); color: var(--dim); letter-spacing: 1px; }
  .badge.UP { color: var(--up); border-color: #1b4a34; }
  .badge.DOWN { color: var(--down); border-color: #56262b; }
  .dotG::before { content: "▮"; color: var(--up); } .dotR::before { content: "▮"; color: var(--down); } .dotD::before { content: "▮"; color: var(--faint); }
  .blot-new td { animation: flash 1.2s 1; }
  @keyframes flash { 0% { background: rgba(240,180,41,0.18); } 100% { background: transparent; } }

  .syslog { margin-top: 12px; }
  .sysline { display: flex; gap: 8px; padding: 3px 0; font-size: 10.5px; color: var(--dim); border-bottom: 1px solid var(--rule); }
  .systag { flex-shrink: 0; width: 44px; letter-spacing: 1px; font-size: 9px; padding-top: 1px; }
  .systag.ALERT { color: var(--down); } .systag.HALT { color: var(--amber); } .systag.BOOT { color: var(--info); } .systag.FLIP { color: var(--amber); }

  @media (max-width: 1100px) { .hero { grid-template-columns: 1fr; } .panel + .panel { border-left: 1px solid var(--edge); border-top: 0; } .cols { grid-template-columns: 1fr; } }
  @media (prefers-reduced-motion: reduce) { .led, .rung.hot, .flip-armed { animation: none; } .blot-new td { animation: none; } }
</style>
</head>
<body>

<div class="cmdbar">
  <span class="led" id="led"></span>
  <span class="deskname">ZGB<span class="amber">/</span>DESK</span>
  <span class="cmditem">strat <b id="cStrat">—</b></span>
  <span class="cmditem">ladder <b id="cMode">—</b></span>
  <span class="cmditem">session <b id="cSession">—</b></span>
  <span class="cmditem">feed <b id="cFeed">—</b></span>
  <span class="clock num" id="clock">--:--:--</span>
</div>

<div class="hero">
  <div class="panel">
    <div class="microlabel">Equity · live account</div>
    <div class="bal num" id="bal">—<small id="balCcy"> USD</small></div>
    <div class="kv">
      <div><div class="microlabel">P&L · 6h</div><div class="v num" id="dayPnl">—</div></div>
      <div><div class="microlabel">session</div><div class="v num" id="sessWL">—</div></div>
      <div><div class="microlabel">pace</div><div class="v num" id="pace">—</div></div>
      <div><div class="microlabel">eta target</div><div class="v num amber" id="eta">—</div></div>
      <div><div class="microlabel">est wins</div><div class="v num info" id="estWins">—</div></div>
    </div>
    <div class="rail"><div class="rail-fill" id="railFill" style="width:0%"></div><div class="rail-tick" style="right:0"></div></div>
    <div class="railmeta num"><span id="railFrom">—</span><span id="railTarget" class="amber">—</span></div>
  </div>

  <div class="panel">
    <div class="microlabel">Risk ladder · martingale exposure</div>
    <div class="ladder" id="ladder"></div>
    <div class="laddermeta num" id="ladderMeta">—</div>
  </div>

  <div class="panel">
    <div class="microlabel">ML gate · adaptive take/skip</div>
    <div class="gate-grid">
      <div><div class="microlabel">status</div><div class="v" id="mlStatus">—</div></div>
      <div><div class="microlabel">threshold · keep</div><div class="v num" id="mlThr">—</div></div>
      <div><div class="microlabel">labels learned live</div><div class="v num" id="mlSeen">—</div></div>
      <div><div class="microlabel">reversal</div><div class="v" id="mlFlip">—</div><div class="microlabel" id="mlFlipMeta" style="margin-top:3px">—</div></div>
    </div>
    <div class="microlabel" style="margin-top:10px">cold-benched</div>
    <div id="mlCold" class="dim">—</div>
  </div>
</div>

<div class="cols">
  <div class="panel">
    <div class="microlabel">Market board · roster · payout-ranked</div>
    <table id="board"><thead><tr>
      <th>asset</th><th class="r">last</th><th class="r">ma10</th><th class="r">ma20</th><th>trend</th><th>candles</th><th class="r">pay</th>
    </tr></thead><tbody></tbody></table>
  </div>

  <div>
    <div class="panel">
      <div class="microlabel">Blotter · last 18 settlements</div>
      <table id="blotter"><thead><tr>
        <th>time</th><th>asset</th><th>side</th><th class="r">stake</th><th class="r">p&l</th><th class="r">rung</th>
      </tr></thead><tbody></tbody></table>
    </div>
    <div class="panel syslog">
      <div class="microlabel">System log · alerts · halts · boots</div>
      <div id="syslog"></div>
    </div>
  </div>
</div>

<script>
const $ = id => document.getElementById(id);
const fmt = (n, d=2) => Number.isFinite(n) ? n.toFixed(d) : '—';
const esc = s => String(s||'').replace(/[<>&]/g, c => ({'<':'&lt;','>':'&gt;','&':'&amp;'}[c]));
const pnlCls = v => v > 0 ? 'up' : v < 0 ? 'down' : 'dim';
const pnlStr = v => (v >= 0 ? '+' : '−') + '$' + Math.abs(v).toFixed(2);

setInterval(() => { $('clock').textContent = new Date().toLocaleTimeString('en-GB', { timeZone: 'Asia/Kuala_Lumpur', hour12: false }) + ' MYT'; }, 1000);

let lastBlotTs = null;

async function refresh() {
  try {
    const s = await (await fetch('/state')).json();
    const lv = s.live || {};
    const bal = lv.balance != null ? lv.balance : (s.sidecar.balance || 0);
    const target = s.target;

    // command bar
    $('cStrat').textContent = (lv.strategy || '—').toUpperCase();
    $('cMode').textContent = (lv.mode || '—') + ' · streak ' + (lv.lossStreak != null ? lv.lossStreak : s.sidecar.lossStreak || 0) + '/' + (lv.maxLossStreak || 6);
    $('cSession').textContent = (lv.wins != null ? lv.wins : s.sidecar.wins || 0) + '/' + (lv.maxWins || 5) + 'W';
    const snapAge = s.snapshot.ts ? (Date.now() - Date.parse(s.snapshot.ts)) / 1000 : 1e9;
    $('cFeed').textContent = snapAge < 30 ? 'LIVE' : snapAge < 300 ? Math.round(snapAge) + 's AGO' : 'DOWN';
    $('led').className = 'led' + (snapAge < 60 ? '' : ' stale');

    // equity
    $('bal').innerHTML = '$' + fmt(bal) + '<small id="balCcy"> USD</small>';
    const sess = lv.session || { W: 0, L: 0, T: 0, pnl: 0 };
    const dayNet = s.equity && s.equity.length > 1 ? bal - s.equity[0].bal : sess.pnl;
    $('dayPnl').textContent = pnlStr(dayNet); $('dayPnl').className = 'v num ' + pnlCls(dayNet);
    $('sessWL').textContent = sess.W + 'W/' + sess.L + 'L' + (sess.T ? '/' + sess.T + 'T' : '') + ' · ' + pnlStr(sess.pnl);
    $('sessWL').className = 'v num ' + pnlCls(sess.pnl);
    $('pace').textContent = s.pace ? pnlStr(s.pace.pnlPerMin * 60) + '/h' : '—';
    $('pace').className = 'v num ' + (s.pace ? pnlCls(s.pace.pnlPerMin) : 'dim');

    if (target && bal < target) {
      if (s.pace && s.pace.pnlPerMin > 0) {
        const mins = (target - bal) / s.pace.pnlPerMin;
        $('eta').textContent = '~' + new Date(Date.now() + mins * 60000).toLocaleTimeString('en-GB', { timeZone: 'Asia/Kuala_Lumpur', hour: '2-digit', minute: '2-digit' }) + ' (' + Math.round(mins) + 'm)';
      } else $('eta').textContent = 'no pace';
      const baseS = (lv.lossStreak === 0 && lv.nextStake) ? lv.nextStake : null;
      if (baseS) { const wp = baseS * 0.87 / bal; $('estWins').textContent = '~' + Math.ceil(Math.log(target / bal) / Math.log(1 + wp)); }
    } else if (target) { $('eta').textContent = 'TARGET ✓'; $('estWins').textContent = '0'; }

    const startB = lv.startBalance || (s.equity && s.equity[0] && s.equity[0].bal) || 0;
    const railPct = target ? Math.min(100, Math.max(0, (bal - startB) / Math.max(0.01, target - startB) * 100)) : 0;
    $('railFill').style.width = railPct + '%';
    $('railFill').style.background = bal >= startB ? 'var(--up)' : 'var(--down)';
    $('railFrom').textContent = 'session open $' + fmt(startB);
    $('railTarget').textContent = target ? 'target $' + fmt(target, 0) : 'no target';

    // risk ladder (signature): rung 0 at bottom, all-in at top; burnt = already lost this streak; hot = current rung
    const lad = s.ladder;
    if (lad) {
      $('ladder').innerHTML = lad.rungs.map((st, k) => {
        const cls = 'rung' + (k < lad.at ? ' burnt' : '') + (k === lad.at ? ' hot' : '') + (k === lad.allInIdx ? ' allin' : '');
        return '<div class="' + cls + '"><span class="rid">R' + k + '</span><span class="rstake num">$' + st.toFixed(2) + '</span></div>';
      }).join('');
      const sumRisk = lad.rungs.slice(lad.at).reduce((a, b) => a + b, 0);
      $('ladderMeta').innerHTML = lad.at === 0
        ? 'flat · full ladder committed: <b class="down">$' + sumRisk.toFixed(2) + '</b> (' + (bal ? (100 * sumRisk / bal).toFixed(0) : '—') + '% of equity)'
        : '<b class="down">rung ' + lad.at + '</b> · remaining to all-in: <b class="down">$' + sumRisk.toFixed(2) + '</b>';
    } else $('ladder').innerHTML = '<div class="dim">no live ladder — bot down?</div>';

    // ml gate
    const ml = lv.ml;
    if (ml) {
      $('mlStatus').textContent = ml.shadow ? 'SHADOW' : 'ACTIVE';
      $('mlStatus').className = 'v ' + (ml.shadow ? 'amber' : 'up');
      $('mlThr').textContent = (ml.thr != null ? ml.thr.toFixed(3) : 'warming') + ' · top ' + Math.round((ml.keep || 0) * 100) + '%';
      $('mlSeen').textContent = ml.liveSeen != null ? ml.liveSeen : '—';
      $('mlFlip').textContent = ml.flip && ml.flip.armed ? 'ARMED' : 'DORMANT';
      $('mlFlip').className = 'v ' + (ml.flip && ml.flip.armed ? 'flip-armed' : 'dim');
      $('mlFlipMeta').textContent = ml.flip && ml.flip.n ? 'shadow fade ' + (ml.flip.wr * 100).toFixed(0) + '% / ' + ml.flip.n + ' · arms >53%' : '—';
      $('mlCold').innerHTML = (ml.coldNames && ml.coldNames.length)
        ? ml.coldNames.map(n => '<span class="chip">' + esc(n) + '</span>').join('')
        : '<span class="dim" style="font-size:11px">none — all assets warm</span>';
    } else { $('mlStatus').textContent = 'OFF'; $('mlStatus').className = 'v dim'; }

    // market board
    const cold = new Set((ml && ml.coldNames) || []);
    const rows = Object.entries(s.snapshot.assets || {}).map(([name, a]) => {
      const trend = a.stackUp ? 'UP' : a.stackDown ? 'DOWN' : 'FLAT';
      const dot = c => c === 'GREEN' ? 'dotG' : c === 'RED' ? 'dotR' : 'dotD';
      return '<tr class="' + (cold.has(name) ? 'board-cold' : '') + '"><td>' + esc(name) + '</td>' +
        '<td class="r num">' + fmt(a.close, 3) + '</td><td class="r num dim">' + fmt(a.m10, 3) + '</td><td class="r num dim">' + fmt(a.m20, 3) + '</td>' +
        '<td><span class="badge ' + trend + '">' + trend + '</span></td>' +
        '<td><span class="' + dot(a.prevColor) + '"></span><span class="' + dot(a.sigColor) + '"></span></td>' +
        '<td class="r num amber">' + (a.payout ? (a.payout * 100).toFixed(0) + '%' : '—') + '</td></tr>';
    });
    $('board').querySelector('tbody').innerHTML = rows.join('') || '<tr><td colspan="7" class="dim">waiting for asset snapshot…</td></tr>';

    // blotter
    const bt = (s.blotter || []).map((t, i) => {
      const fresh = i === 0 && t.ts !== lastBlotTs && lastBlotTs !== null;
      const res = t.result === 'WIN' ? 'up' : t.result === 'LOSS' ? 'down' : 'dim';
      return '<tr class="' + (fresh ? 'blot-new' : '') + '"><td class="num dim">' + new Date(t.ts).toLocaleTimeString('en-GB', { timeZone: 'Asia/Kuala_Lumpur', hour12: false }) + '</td>' +
        '<td>' + esc(t.asset) + '</td><td class="' + (t.dir === 'HIGHER' ? 'up' : 'down') + '">' + (t.dir === 'HIGHER' ? 'BUY ▲' : 'SELL ▼') + '</td>' +
        '<td class="r num">$' + fmt(t.stake) + '</td><td class="r num ' + res + '">' + pnlStr(t.pnl || 0) + '</td>' +
        '<td class="r num ' + (t.rung >= 3 ? 'down' : 'dim') + '">' + t.rung + '</td></tr>';
    });
    if (s.blotter && s.blotter[0]) lastBlotTs = s.blotter[0].ts;
    $('blotter').querySelector('tbody').innerHTML = bt.join('') || '<tr><td colspan="6" class="dim">no settlements yet</td></tr>';

    // system log
    $('syslog').innerHTML = (s.events || []).map(e =>
      '<div class="sysline"><span class="systag ' + e.type + '">' + e.type + '</span><span>' + esc(e.text.replace(/^#\\d+\\s*/, '').split('\\n')[0]) + '</span></div>'
    ).join('') || '<div class="sysline"><span class="systag dim">—</span><span class="dim">no system events</span></div>';
  } catch (e) { $('cFeed').textContent = 'ERR'; }
}
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>`;

const server = http.createServer((req, res) => {
  if (req.url === '/state') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(getState()));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(html);
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`desk up: http://localhost:${PORT}/`);
  console.log(`reads from ${LOGS}`);
});
