// launch-stack: one-command bring-up/tear-down of the full trading stack, with verification gates between steps.
// Replaces the manual 4-step dance (Chrome → probe → autotrader → watchdog) that caused the 2026-06-12 fumbles
// (--restore-last-session landing on Chrome sync page; bot launched against a cold un-seeded page).
//
//   node tools/launch-stack.js            bring up: kill leftovers → Chrome → verify traderoom+WS+candles → autotrader + watchdog
//   node tools/launch-stack.js --kill     tear down everything (autotrader, watchdog, debug Chrome) and exit
//   node tools/launch-stack.js --force    bring up even inside the maintenance window
//
// Env is passed through to the autotrader: ACCOUNT, MART_MODE, STRATEGY, RECOVERY_SEQ, TARGET_BAL, RESUME, etc.
// The launcher stays alive while the autotrader runs (so a background task notifies on session end) and
// kills the watchdog when the autotrader exits. Exit code = autotrader's exit code.
const { spawn, execSync } = require('child_process');
const net = require('net');
const path = require('path');
const fs = require('fs');
// Mark the Chrome profile as cleanly-exited so a prior force-kill doesn't trigger the "Restore pages?" bubble OR a silent
// session-restore that duplicates the traderoom tab. Run right before spawning Chrome (after any kill). (user 2026-06-23)
function markCleanExit(profile) {
  try {
    const pf = path.join(profile, 'Default', 'Preferences');
    if (!fs.existsSync(pf)) return;
    const j = JSON.parse(fs.readFileSync(pf, 'utf8'));
    j.profile = j.profile || {};
    j.profile.exit_type = 'Normal';
    j.profile.exited_cleanly = true;
    fs.writeFileSync(pf, JSON.stringify(j));
  } catch (e) { /* best-effort; ignore */ }
}
const ROOT = path.join(__dirname, '..');
const CHROME = 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe';
const PROFILE = 'D:\\portable\\data\\chrome-iq-debug-profile';
const PORT = 9222;
const KILL = process.argv.includes('--kill');
const FORCE = process.argv.includes('--force');
const log = m => console.log(`[stack] ${m}`);

function psKill(label, filter) {
  // kill processes by command-line match — never touches the user's normal Chrome
  const cmd = `Get-CimInstance Win32_Process -Filter \\"Name='${filter.exe}'\\" -ErrorAction SilentlyContinue | Where-Object { ${filter.where} } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue; $_.ProcessId }`;
  try { const outp = execSync(`powershell -NoProfile -Command "${cmd}"`, { encoding: 'utf8' }).trim();
    log(`${label}: ${outp ? 'killed PID(s) ' + outp.split(/\s+/).join(',') : 'none running'}`);
  } catch (e) { log(`${label}: kill error (${e.message.split('\n')[0]})`); }
}
function killStack() {
  psKill('autotrader/watchdog', { exe: 'node.exe', where: "$_.CommandLine -like '*autotrader.js*' -or $_.CommandLine -like '*recovery-watch.js*'" });
  psKill('debug Chrome',        { exe: 'chrome.exe', where: "$_.CommandLine -like '*chrome-iq-debug-profile*' -or $_.CommandLine -like '*remote-debugging-port=" + PORT + "*'" });
}
const portUp = () => new Promise(res => { const s = net.connect(PORT, '127.0.0.1'); s.once('connect', () => { s.destroy(); res(true); }); s.once('error', () => res(false)); setTimeout(() => { s.destroy(); res(false); }, 1500); });
const sleep = ms => new Promise(r => setTimeout(r, ms));

function inMaintenance() {
  // IQ Option maintenance ~15:45–17:15 MYT (UTC+8); refuse to launch 15:40–17:15 so a session doesn't start into a dead market
  const myt = new Date(Date.now() + 8 * 3600 * 1000);
  const hm = myt.getUTCHours() * 60 + myt.getUTCMinutes();
  return hm >= 15 * 60 + 40 && hm <= 17 * 60 + 15;
}

async function verifyPage() {
  // gate 2: traderoom open + logged in + trading WS flowing + candle history available (>=60 closes)
  const { chromium } = require(path.join(ROOT, 'node_modules', 'playwright-core'));
  const b = await chromium.connectOverCDP(`http://127.0.0.1:${PORT}`, { timeout: 30000 });
  const ctx = b.contexts()[0];
  let page = ctx.pages().find(p => /iqoption\.com\/traderoom/i.test(p.url()));
  if (!page) {
    page = ctx.pages()[0] || await ctx.newPage();
    log('navigating to traderoom...');
    await page.goto('https://iqoption.com/traderoom', { waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => log('nav note: ' + e.message.split('\n')[0]));
    await sleep(8000);
  }
  if (!/traderoom/i.test(page.url())) throw new Error(`page is on ${page.url()} — not traderoom (login may have expired; log in manually in the debug Chrome)`);
  const hasLogin = await page.evaluate(() => !!document.querySelector('input[type=password], form[action*=login]')).catch(() => false);
  if (hasLogin) throw new Error('login form detected — session expired, log in manually in the debug Chrome then re-run');
  // hook outbound WS (launcher-private name; doesn't clash with the autotrader's hook)
  await page.evaluate(() => { if (!window.__lsHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__lsock = this; } catch (e) {} return O.call(this, d); }; window.__lsHooked = true; } });
  let wsOk = false;
  for (let i = 0; i < 30; i++) { wsOk = await page.evaluate(() => !!(window.__lsock && window.__lsock.readyState === 1)); if (wsOk) break; await sleep(2000); }
  if (!wsOk) throw new Error('trading WS not ready after 60s');
  log('traderoom up, logged in, WS ready');
  // candle test-fetch: ALL 18 roster assets, require each >=60 closed candles before greenlighting — so the autotrader's
  // startup SEED isn't cold (2026-06-15 fix: probing only XAUUSD greenlit while assets were still unseeded → 1-asset cold start).
  // get-candles is a history fetch — works for any active_id without an open panel (SELF_SUBSCRIBE handles the live streams).
  const IDS = [2045, 2048, 1971, 1973, 2050, 1857, 1941, 2270, 2155, 2149, 76, 78, 84, 1382, 2119, 2113, 2130, 2123];  // 18-asset roster (user 2026-06-26)
  const NAMES = { 2045:'FR40', 2048:'AUS200', 1971:'US500', 1973:'US30', 2050:'EU50', 1857:'XAUUSD', 1941:'ETH', 2270:'BTC', 2155:'DASH', 2149:'DOT', 76:'EURUSD', 78:'USDCHF', 84:'GBPJPY', 1382:'USDHKD', 2119:'CADCHF', 2113:'AUDJPY', 2130:'AUDNZD', 2123:'USDSEK' };
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const got = {}; for (const id of IDS) got[id] = 0; const reqAsset = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqAsset[p.request_id]; if (id != null) got[id] = Math.max(got[id], p.msg.candles.length); } });
  const ready = () => IDS.filter(id => got[id] >= 60).length;
  for (let attempt = 1; attempt <= 15 && ready() < IDS.length; attempt++) {
    for (const id of IDS) { const rid = 'lsprobe' + attempt + '-' + id; reqAsset[rid] = id;
      await page.evaluate(o => { const s = window.__lsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name: 'sendMessage', request_id: rid, msg: { name: 'get-candles', version: '2.0', body: { active_id: id, size: 60, to: Math.floor(Date.now() / 1000), count: 100, only_closed: true } } });
      await sleep(120); }
    await sleep(attempt < 3 ? 3500 : 4500);
    if (ready() < IDS.length) log(`  feed warming (${ready()}/${IDS.length} ≥60; cold: ${IDS.filter(id => got[id] < 60).map(id => NAMES[id]).join(',')}; attempt ${attempt}/15)...`);
  }
  await client.detach().catch(() => {});
  const warm = ready();
  if (warm < IDS.length - 1) throw new Error(`only ${warm}/${IDS.length} assets warmed (cold: ${IDS.filter(id => got[id] < 60).map(id => NAMES[id]).join(',')}) after 15 tries — feed not ready`);  // allow 1 laggard (thin exotic)
  log(`candle history flowing (${warm}/${IDS.length} assets warm)`);
  // Minimize the Chrome window via CDP (feed stays full-speed thanks to the --disable-*-throttling/backgrounding launch flags).
  // OFF by default (user 2026-06-19 — wants the window visible). Set MINIMIZE_CHROME=1 to re-enable.
  if (process.env.MINIMIZE_CHROME === '1') {
    try {
      const ps = await page.context().newCDPSession(page);
      const { targetInfo } = await ps.send('Target.getTargetInfo');
      const bs = await b.newBrowserCDPSession();
      const { windowId } = await bs.send('Browser.getWindowForTarget', { targetId: targetInfo.targetId });
      await bs.send('Browser.setWindowBounds', { windowId, bounds: { windowState: 'minimized' } });
      await ps.detach().catch(() => {});
      log('chrome window minimized');
    } catch (e) { log('minimize note: ' + e.message.split('\n')[0]); }
  } else { log('chrome window left visible (MINIMIZE_CHROME!=1)'); }
  await sleep(2500);  // let warmth settle before the autotrader seeds
}

(async () => {
  if (KILL) { killStack(); await sleep(2000); log(`port ${PORT} up after kill: ${await portUp()}`); return; }
  if (inMaintenance() && !FORCE) { log('REFUSED: inside IQ Option maintenance window (~15:45–17:15 MYT). Market is dead — use --force to override.'); process.exit(2); }

  log('step 0: clean slate (kill leftovers)');
  killStack(); await sleep(2000);

  log('step 1: launch debug Chrome → traderoom');
  markCleanExit(PROFILE);  // (user 2026-06-23) mark profile cleanly-exited so Chrome shows NO restore bubble AND does NOT auto-restore the old tab (which was duplicating the traderoom tab). Authoritative fix vs the crash-bubble flags.
  spawn(CHROME, [`--remote-debugging-port=${PORT}`, `--user-data-dir=${PROFILE}`, '--no-first-run', '--no-default-browser-check', '--disable-background-timer-throttling', '--disable-backgrounding-occluded-windows', '--disable-renderer-backgrounding', '--disable-session-crashed-bubble', 'https://iqoption.com/traderoom'], { detached: true, stdio: 'ignore' }).unref();
  let up = false;
  for (let i = 0; i < 30; i++) { await sleep(2000); if (await portUp()) { up = true; break; } }
  if (!up) { log('FATAL: CDP port never came up'); process.exit(1); }
  log('CDP port up');

  log('step 2: verify page (traderoom, login, WS, candles)');
  try { await verifyPage(); } catch (e) { log('FATAL: ' + e.message); process.exit(1); }

  // step 2.5: DYNAMIC ROSTER (user 2026-06-27) — pick the top-N OTC assets by LIVE payout, write logs/roster.json, and point
  // the autotrader at it (ROSTER_FILE). Safe: on any failure the autotrader falls back to its hard-coded default roster.
  if (process.env.DYNAMIC_ROSTER === '1') {
    const rosterFile = process.env.ROSTER_FILE || path.join(ROOT, 'logs', 'roster.json');
    log(`step 2.5: pick top-${process.env.ROSTER_N || 18} roster by live payout`);
    try {
      execSync('node tools/pick-roster.js', { cwd: ROOT, env: { ...process.env, ROSTER_FILE: rosterFile }, stdio: 'inherit', timeout: 70000 });
      process.env.ROSTER_FILE = rosterFile;
    } catch (e) { log('roster pick failed (' + String(e.message || '').split('\n')[0] + ') — autotrader will use its default roster'); delete process.env.ROSTER_FILE; }
  }

  log('step 3: start autotrader + recovery watchdog');
  const bot = spawn('node', ['src/autotrader.js'], { cwd: ROOT, env: process.env, stdio: 'inherit' });
  const dog = spawn('node', ['tools/recovery-watch.js'], { cwd: ROOT, env: process.env, stdio: ['ignore', 'pipe', 'pipe'] });
  dog.stdout.on('data', d => process.stdout.write(String(d).split('\n').filter(Boolean).map(l => `[watch] ${l}`).join('\n') + '\n'));
  dog.stderr.on('data', d => process.stderr.write(`[watch:err] ${d}`));
  dog.on('exit', c => { if (c === 7) log('⚠️ WATCHDOG ALERT (exit 7) — see [watch] lines above'); else log(`watchdog exited (${c})`); });
  bot.on('exit', c => { log(`autotrader exited (${c}) — stopping watchdog`); try { dog.kill(); } catch (_) {} process.exit(c == null ? 1 : c); });
  process.on('SIGTERM', () => { try { bot.kill(); dog.kill(); } catch (_) {} });
  process.on('SIGINT', () => { try { bot.kill(); dog.kill(); } catch (_) {} });
})().catch(e => { console.error('[stack] FATAL:', e.message); process.exit(1); });
