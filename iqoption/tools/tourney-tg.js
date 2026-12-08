// Tournament Telegram monitor (user 2026-07-11): the bot runs with TG_QUIET=1 (no per-result spam); THIS owns TG.
//   - IMMEDIATE push on important events: each $10 milestone crossing, WON (>=target), WIPED (<=$0.5)
//   - COMPILED SUMMARY push every 5 combined results (across both bots)
// Idempotent via logs/tourney-tg-state.json — safe to invoke on a loop every ~25s.
// Exit code 2 when BOTH bots are decided (won/wiped) so the caller can finalize + screenshot.
const fs = require('fs'), https = require('https'), os = require('os'), path = require('path');
const IQ = path.join(__dirname, '..');
const STATE = path.join(IQ, 'logs', 'tourney-tg-state.json');
const MILESTONES = [110, 120, 130, 140];
const TARGET = Number(process.env.TG_TARGET || 150);
const SUMMARY_EVERY = 5;

// --- TG creds (same resolution as tg-push.js) ---
const envCandidates = [
  process.env.IQOPTION_TG_ENV,
  path.join(IQ, '..', '..', '..', 'config', 'telegram.env'),
  path.join(os.homedir(), '.claude', 'channels', 'telegram', '.env'),
].filter(Boolean);
let envText = null;
for (const p of envCandidates) { try { envText = fs.readFileSync(p, 'utf8'); break; } catch (_) {} }
if (!envText) { console.error('no telegram env'); process.exit(1); }
const tok = (envText.match(/TELEGRAM_BOT_TOKEN=(.+)/) || [])[1]?.trim();
const cid = (envText.match(/TELEGRAM_CHAT_ID=(.+)/) || [])[1]?.trim();
function send(text) {
  return new Promise(res => {
    const data = JSON.stringify({ chat_id: cid, text });
    const req = https.request({ hostname: 'api.telegram.org', path: `/bot${tok}/sendMessage`, method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) }, timeout: 8000 },
      r => { r.on('data', () => {}); r.on('end', res); });
    req.on('error', res); req.on('timeout', () => { req.destroy(); res(); });
    req.write(data); req.end();
  });
}

const bots = JSON.parse(fs.readFileSync(path.join(IQ, 'logs', 'tournament-bots.json'), 'utf8'));
const read = sub => { try { return JSON.parse(fs.readFileSync(path.join(IQ, `logs-${sub}`, 'live-status.json'), 'utf8')); } catch (_) { return null; } };
let st; try { st = JSON.parse(fs.readFileSync(STATE, 'utf8')); } catch (_) { st = { started: false, lastBatch: 0, seen: {} }; }
if (!st.seen) st.seen = {};
const nowMyt = new Date(Date.now() + 8 * 3600 * 1000).toISOString().slice(11, 16) + ' MYT';
const trades = s => s ? (s.session.W + s.session.L + s.session.T) : 0;
const statusOf = s => s.balance >= TARGET ? 'WON' : s.balance <= 0.5 ? 'WIPED' : 'live';
// max win / max loss streak from the bot's RESULT log.
// maxL MUST come from the bot's OWN ladder counter ("streak N/6" on each RESULT line), NOT from counting consecutive
// LOSS lines: every relaunch (self-heal / resume) restarts the ladder at rung 0 (LOSS_STREAK_INIT is never passed),
// so two separate loss runs either side of a restart would glue into one phantom streak — that's how a "maxL 8"
// appeared under an L6 ladder (impossible: 6 in a row wipes). Bug found + fixed 2026-07-14.
// maxW has no such counter, so it's still line-derived — but a relaunch can only SPLIT a win run, never inflate it.
function streaks(sub) {
  let files = [];
  try { files = fs.readdirSync(path.join(IQ, `logs-${sub}`)).filter(f => f.startsWith('autotrader.log')); } catch (_) {}
  files.sort((a, b) => (a === 'autotrader.log' ? 1 : 0) - (b === 'autotrader.log' ? 1 : 0) || a.localeCompare(b)); // archives first, current last
  let text = '';
  for (const f of files) { try { text += fs.readFileSync(path.join(IQ, `logs-${sub}`, f), 'utf8') + '\n'; } catch (_) {} }
  let maxW = 0, cw = 0, m;
  const re = /RESULT (WIN|LOSS|TIE)/g;
  while ((m = re.exec(text))) {
    if (m[1] === 'WIN') { cw++; if (cw > maxW) maxW = cw; }
    else if (m[1] === 'LOSS') { cw = 0; }
  }
  let maxL = 0, r;                                    // deepest ladder rung the bot itself reported
  const reL = /RESULT LOSS[^\n]*?streak (\d+)\/\d+/g;
  while ((r = reL.exec(text))) { const n = Number(r[1]); if (n > maxL) maxL = n; }
  return { maxW, maxL };
}

const data = {}, events = [];
let combined = 0;
for (const b of bots) {
  const s = read(b.sub); data[b.sub] = s;
  const seen = st.seen[b.sub] || (st.seen[b.sub] = { ms: [], won: false, wiped: false });
  if (!s) continue;
  combined += trades(s);
  for (const m of MILESTONES) if (s.balance >= m && s.balance < TARGET && !seen.ms.includes(m)) { seen.ms.push(m); events.push(`🎯 ${b.label} reached $${m}  (bal $${s.balance.toFixed(2)}, ${s.session.W}W/${s.session.L}L)`); }
  if (s.balance >= TARGET && !seen.won) { seen.won = true; events.push(`🏆 ${b.label} WON — $${s.balance.toFixed(2)} (${s.session.W}W/${s.session.L}L)`); }
  if (s.balance <= 0.5 && !seen.wiped) { seen.wiped = true; events.push(`💀 ${b.label} WIPED — $${s.balance.toFixed(2)} (${s.session.W}W/${s.session.L}L)`); }
}
function summary(tag) {
  let t = `📊 Tourney ${tag} · ${nowMyt}`;
  for (const b of bots) {
    const s = data[b.sub];
    if (!s) { t += `\n\n${b.label}\n  (no data yet)`; continue; }
    const last = s.last ? `${s.last.kind} ${s.last.asset} ${s.last.dir}` : '-';
    const k = streaks(b.sub);
    const wrDen = s.session.W + s.session.L;
    const wrStr = wrDen ? (100 * s.session.W / wrDen).toFixed(1) + '%' : '-';
    t += `\n\n${b.label}\n  $${s.balance.toFixed(2)} · ${statusOf(s)} · ${s.session.W}W/${s.session.L}L (WR ${wrStr}) · cur streak ${s.lossStreak}\n  max win ${k.maxW} · max loss ${k.maxL} · last ${last}`;
  }
  return t;
}

(async () => {
  const msgs = [];
  if (events.length) msgs.push(events.join('\n'));
  const batch = Math.floor(combined / SUMMARY_EVERY);
  const force = process.argv.includes('--now');
  if (!st.started) { st.started = true; st.lastBatch = batch; msgs.push(summary('START — Bot A (BB-breakout) vs #2 (seq0+PSAR) · DIGITAL')); }
  else if (force) { st.lastBatch = batch; msgs.push(summary('(on demand)')); }
  else if (batch > (st.lastBatch || 0)) { st.lastBatch = batch; msgs.push(summary(`(after ${batch * SUMMARY_EVERY} results)`)); }
  for (const m of msgs) await send(m);
  try { fs.writeFileSync(STATE, JSON.stringify(st)); } catch (_) {}
  // DECIDED as soon as EITHER bot wins OR wipes (user 2026-07-11: "once a bot wipes, stop the tourney").
  const decided = bots.some(b => { const s = data[b.sub]; return s && (s.balance >= TARGET || s.balance <= 0.5); });
  process.exit(decided ? 2 : 0);
})();
