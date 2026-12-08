// Health watchdog. Runs alongside the autotrader. Checks every CHECK_MS (default 6 min).
// SILENT when healthy. Alerts ONLY on issues (notification reaches the assistant via Monitor stdout).
const http = require('http');
const fs = require('fs');
const LOG = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\autotrader.log';
const CHECK_EVERY = Number(process.env.CHECK_MS || 360000);     // 6 min
const LOG_STALE_MIN = Number(process.env.LOG_STALE_MIN || 8);    // log must update within this many min (bot heartbeats every 5 min, so 8 gives slack)
const STALE_SKIPS_PER_ASSET = Number(process.env.STALE_SKIPS_PER_ASSET || 4);  // alert if any asset has >=N "fresh=false" skips in the recent window
const PLACE_FAIL_THRESHOLD = Number(process.env.PLACE_FAIL_THRESHOLD || 2);    // alert if >=N PLACE-FAIL lines in the recent window
const WATCHDOG_START_MS = Date.now();

function checkCDP() {
  return new Promise(r => {
    const req = http.get('http://127.0.0.1:9222/json/version', { timeout: 3000 }, res => { r(res.statusCode === 200); res.resume(); });
    req.on('error', () => r(false));
    req.on('timeout', () => { req.destroy(); r(false); });
  });
}

// Look back N lines and pluck the last [hb] state so an alert can suggest a precise resume command.
function lastHbState(lines) {
  const hb = [...lines].reverse().find(l => l.includes('[hb] '));
  if (!hb) return null;
  const m = hb.match(/wins=(\d+) lossStreak=(\d+) bal~\$([\d.]+) stake=\$([\d.]+)/);
  if (!m) return null;
  return { wins: Number(m[1]), lossStreak: Number(m[2]), bal: Number(m[3]), stake: Number(m[4]) };
}

async function check() {
  const issues = [];
  // 1. CDP up?
  if (!(await checkCDP())) issues.push('CDP DOWN — Chrome closed or unreachable on :9222');
  // 2. Log freshness + seed + recent activity
  let logAgeMin = Infinity, seedLine = '', lines = [];
  try {
    const stat = fs.statSync(LOG);
    logAgeMin = (Date.now() - stat.mtimeMs) / 60000;
    lines = fs.readFileSync(LOG, 'utf8').split('\n');
    seedLine = [...lines].reverse().find(l => l.startsWith('SEED ')) || '';
  } catch (e) { issues.push('log read failed: ' + e.message); }
  // only alert if log was last written AFTER the watchdog started AND is now stale (else it's from a prior session)
  try {
    const stat = fs.statSync(LOG);
    if (logAgeMin > LOG_STALE_MIN && stat.mtimeMs > WATCHDOG_START_MS) issues.push(`LOG STALE — no update in ${logAgeMin.toFixed(1)} min (bot likely stopped or hung)`);
  } catch (e) {}
  // 3. Seed populated (>=60 per charted asset)?
  if (seedLine) {
    const counts = [...seedLine.matchAll(/=(\d+)/g)].map(x => Number(x[1])).filter(n => n > 0);
    if (counts.length && Math.min(...counts) < 60) {
      issues.push(`SEED UNDER-POPULATED — min charted asset = ${Math.min(...counts)} candles (need >=60 for MA60). Likely fix: kill+relaunch (Chrome was cold at first launch).`);
    }
  } else if (logAgeMin < 30) {
    issues.push('no SEED line in recent log');
  }
  // 4. PLACE-FAIL repetition — scoped to CURRENT SESSION (lines after the most recent SEED).
  // Each session writes one SEED line near startup, so anchoring on it isolates this session's activity from prior ones.
  let sessionStart = 0;
  for (let i=lines.length-1; i>=0; i--) { if (lines[i].startsWith('SEED ')) { sessionStart = i; break; } }
  const window = lines.slice(sessionStart);
  const placeFailCount = window.filter(l => l.startsWith('PLACE-FAIL')).length;
  if (placeFailCount >= PLACE_FAIL_THRESHOLD) {
    issues.push(`PLACE-FAILs repeating — ${placeFailCount} PLACE-FAIL lines in last 200 log entries. Orders being rejected. Inspect: ${window.filter(l=>l.startsWith('PLACE-FAIL')).slice(-3).join(' | ')}`);
  }
  // 5. Per-asset stale: count "fresh=false" skips per asset; alert if any asset >= threshold (its price feed has gone stale repeatedly)
  const skipCounts = {};
  for (const l of window) { const m = l.match(/\[skip ([A-Z0-9/]+)\].* fresh=false/); if (m) skipCounts[m[1]] = (skipCounts[m[1]]||0)+1; }
  const hotStale = Object.entries(skipCounts).filter(([_,n]) => n >= STALE_SKIPS_PER_ASSET);
  if (hotStale.length) {
    issues.push('PER-ASSET STALE FEED — ' + hotStale.map(([a,n]) => `${a}=${n} stale-skips`).join(', ') + '. Asset price feed is throttled (live: rare; demo: common). Consider reducing charts or refocusing.');
  }
  // 6. Pending stuck (PLACE line with no subsequent PLACED ok within 10 lines = likely missed link)
  const placeLines = window.map((l,i)=>({l,i})).filter(x=>x.l.startsWith('PLACE '));
  for (const p of placeLines.slice(-5)) {
    const after = window.slice(p.i+1, p.i+15);
    if (!after.some(l => l.startsWith('PLACED ok')) && !after.some(l => l.includes('PLACE timeout'))) {
      // ignore the very most recent placements (haven't had time to settle yet)
      if (placeLines.indexOf(p) < placeLines.length - 1) {
        issues.push(`PLACE may be stuck — "${p.l.slice(0,80)}" has no PLACED-ok within 15 log entries`);
        break;
      }
    }
  }

  if (issues.length) {
    console.log('[watchdog ALERT] ' + new Date().toISOString());
    issues.forEach(i => console.log('  - ' + i));
    const hb = lastHbState(lines);
    if (hb) {
      console.log(`  last [hb]: wins=${hb.wins} lossStreak=${hb.lossStreak} bal~$${hb.bal} stake=$${hb.stake}`);
      // NOTE: wins always reset to 0 per user rule — only loss-streak + stake carry. Use RESUME=1 to auto-pull these from the last [hb].
      console.log(`  resume hint: RESUME=1 LOSS_STREAK_INIT=${hb.lossStreak} STAKE_INIT=${hb.stake} <plus ACCOUNT/MART_MODE> node src/autotrader.js`);
    }
    console.log('  recent log tail:');
    lines.slice(-10).forEach(l => l && console.log('    ' + l));
  }
}

console.log(`[watchdog UP] check every ${CHECK_EVERY/60000}min — alerts on: CDP down · log stale>${LOG_STALE_MIN}min · seed<60 · PLACE-FAIL>=${PLACE_FAIL_THRESHOLD} · per-asset stale-skips>=${STALE_SKIPS_PER_ASSET} · stuck PLACE`);
setInterval(check, CHECK_EVERY);
// No immediate check — give the autotrader CHECK_EVERY to write its first log entries.
