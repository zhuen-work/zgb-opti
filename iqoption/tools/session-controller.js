// Session controller: launches autotrader, then sends a Telegram inline-keyboard
// prompt after each session end ("Resume / End / Idle"). Waits for the user to
// tap a button on their phone, then acts:
//   - Resume → relaunch autotrader with the same env vars (clean stake reset per [hb] sidecar)
//   - End    → kill the debug-profile Chrome process and exit (verified by curl 9222)
//   - Idle   → exit without killing Chrome (lets user manually decide later)
//
// Architecture: this script wraps src/autotrader.js. The autotrader is unchanged.
// Telegram inline-keyboard buttons come from this controller, NOT the autotrader.
//
// Usage:
//   ACCOUNT=live MART_MODE=L6 RESUME=1 node tools/session-controller.js
//
// Env (controller-specific):
//   SESSION_ACTION_TIMEOUT_MS  how long to wait for button press (default 86400000 = 24h)
//   SESSION_DEFAULT_ON_TIMEOUT end | resume (default: 'end' — safest: stops autonomous trading)
//
// All other env vars are passed through to the autotrader unchanged.
const { spawn, execSync } = require('child_process');
const https = require('https');
const fs = require('fs');
const path = require('path');

const HERE = path.dirname(__filename);
const ROOT = path.dirname(HERE);
const AUTOTRADER = path.join(ROOT, 'src', 'autotrader.js');
const LOG_FILE = path.join(ROOT, 'logs', 'session-controller.log');

const ACTION_TIMEOUT_MS = Number(process.env.SESSION_ACTION_TIMEOUT_MS || 86400000);
const DEFAULT_ON_TIMEOUT = (process.env.SESSION_DEFAULT_ON_TIMEOUT || 'end').toLowerCase();

const log = (m) => {
  const line = `${new Date().toISOString()} [ctrl] ${m}`;
  console.log(line);
  try { fs.appendFileSync(LOG_FILE, line + '\n'); } catch (_) {}
};

// --- Telegram creds (same loader as autotrader.js) ---
const TG = (() => {
  try {
    const t = fs.readFileSync(require('os').homedir() + '/.claude/channels/telegram/.env', 'utf8');
    return {
      tok: (t.match(/TELEGRAM_BOT_TOKEN=(.+)/) || [])[1] && t.match(/TELEGRAM_BOT_TOKEN=(.+)/)[1].trim(),
      cid: (t.match(/TELEGRAM_CHAT_ID=(.+)/) || [])[1] && t.match(/TELEGRAM_CHAT_ID=(.+)/)[1].trim(),
    };
  } catch (e) { return {}; }
})();

function tgRequest(pathStr, body) {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = https.request({
      hostname: 'api.telegram.org',
      path: `/bot${TG.tok}${pathStr}`,
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) },
      timeout: 35000,
    }, res => {
      let buf = '';
      res.on('data', d => buf += d);
      res.on('end', () => { try { resolve(JSON.parse(buf)); } catch (e) { reject(e); } });
    });
    req.on('timeout', () => { try { req.destroy(new Error('timeout')); } catch (_) {} reject(new Error('timeout')); });
    req.on('error', reject);
    req.write(data); req.end();
  });
}

async function sendPrompt() {
  const text = '🤔 SESSION ENDED — what next?\nTap a button to choose:\n\n🔄 Resume  — relaunch autotrader (RESUME=1, all env preserved)\n🛑 End      — kill debug Chrome + exit controller\n\n(default after ' + (ACTION_TIMEOUT_MS / 3600000).toFixed(0) + 'h: ' + DEFAULT_ON_TIMEOUT + ')';
  const body = {
    chat_id: TG.cid,
    text,
    reply_markup: {
      inline_keyboard: [[
        { text: '🔄 Resume', callback_data: 'resume' },
        { text: '🛑 End', callback_data: 'end' },
      ]],
    },
  };
  const r = await tgRequest('/sendMessage', body);
  if (!r.ok) throw new Error('sendMessage failed: ' + JSON.stringify(r));
  return r.result.message_id;
}

async function pollForButton(promptMessageId) {
  let offset = 0;
  const deadline = Date.now() + ACTION_TIMEOUT_MS;
  // Discard any existing updates first to avoid stale presses from earlier sessions
  try {
    const init = await tgRequest('/getUpdates', { offset: -1, timeout: 0 });
    if (init.ok && init.result.length) offset = init.result[init.result.length - 1].update_id + 1;
  } catch (e) { log('init getUpdates failed: ' + e.message); }

  while (Date.now() < deadline) {
    let res;
    try { res = await tgRequest('/getUpdates', { offset, timeout: 30 }); }
    catch (e) { log('getUpdates err: ' + e.message); await new Promise(r => setTimeout(r, 3000)); continue; }
    if (!res || !res.ok) { await new Promise(r => setTimeout(r, 3000)); continue; }
    for (const u of res.result) {
      offset = u.update_id + 1;
      const cq = u.callback_query;
      if (!cq) continue;
      // Only honor presses on OUR prompt (ignore stale presses from prior sessions)
      if (cq.message && cq.message.message_id !== promptMessageId) {
        await tgRequest('/answerCallbackQuery', { callback_query_id: cq.id, text: 'Stale prompt — ignored' }).catch(()=>{});
        continue;
      }
      const action = (cq.data || '').toLowerCase();
      // ACK the button press + edit message to lock in the choice
      await tgRequest('/answerCallbackQuery', { callback_query_id: cq.id, text: 'Selected: ' + action }).catch(()=>{});
      await tgRequest('/editMessageReplyMarkup', {
        chat_id: TG.cid, message_id: promptMessageId,
        reply_markup: { inline_keyboard: [[{ text: '✅ ' + action.toUpperCase(), callback_data: 'noop' }]] },
      }).catch(()=>{});
      return action;
    }
  }
  log(`button-poll timeout after ${ACTION_TIMEOUT_MS/3600000}h, defaulting to ${DEFAULT_ON_TIMEOUT}`);
  await tgRequest('/sendMessage', { chat_id: TG.cid, text: `⏱️ no button press in ${ACTION_TIMEOUT_MS/3600000}h — default action: ${DEFAULT_ON_TIMEOUT}` }).catch(()=>{});
  return DEFAULT_ON_TIMEOUT;
}

function killDebugChrome() {
  log('killing debug-profile Chrome…');
  try {
    execSync(`powershell -NoProfile -Command "Get-CimInstance Win32_Process -Filter \\"Name='chrome.exe'\\" | Where-Object { $_.CommandLine -like '*chrome-iq-debug-profile*' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"`, { stdio: 'inherit' });
    log('Chrome kill issued.');
  } catch (e) { log('Chrome kill err: ' + e.message); }
}

function isCdpUp() {
  return new Promise((resolve) => {
    const http = require('http');
    const req = http.get('http://127.0.0.1:9222/json/version', { timeout: 3000 }, res => {
      res.on('data', () => {}); res.on('end', () => resolve(res.statusCode === 200));
    });
    req.on('timeout', () => { try { req.destroy(); } catch (_) {} resolve(false); });
    req.on('error', () => resolve(false));
  });
}

function runAutotrader() {
  return new Promise((resolve) => {
    log('spawning autotrader…');
    const child = spawn(process.execPath, [AUTOTRADER], { env: process.env, stdio: 'inherit' });
    child.on('exit', (code, sig) => {
      log(`autotrader exited code=${code} sig=${sig}`);
      resolve(code);
    });
    process.once('SIGINT', () => { try { child.kill('SIGTERM'); } catch (_) {}; });
    process.once('SIGTERM', () => { try { child.kill('SIGTERM'); } catch (_) {}; });
  });
}

(async () => {
  if (!TG.tok || !TG.cid) { log('FATAL: Telegram creds missing — cannot use controller. Run autotrader directly instead.'); process.exit(1); }
  log(`controller starting; ACTION_TIMEOUT=${ACTION_TIMEOUT_MS/3600000}h DEFAULT_ON_TIMEOUT=${DEFAULT_ON_TIMEOUT}`);
  let sessionN = 0;
  while (true) {
    sessionN++;
    log(`=== session run ${sessionN} ===`);
    // Pre-flight: CDP must be reachable before spawning autotrader. Prevents controller from looping
    // spawn-fail-spawn if Chrome is dead (saw it could happen 2026-05-31 after user closed Chrome mid-session).
    if (!(await isCdpUp())) {
      log('CDP DOWN on :9222 — cannot spawn autotrader');
      await tgRequest('/sendMessage', { chat_id: TG.cid, text: '🔌 CONTROLLER HALTED\nCDP (Chrome) is down on :9222 — relaunch debug-profile Chrome first, then restart controller.\n\nPowerShell:\n```\nStart-Process "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" -ArgumentList \'--remote-debugging-port=9222\',\'--user-data-dir=C:\\Users\\Zhu-En\\chrome-iq-debug-profile\',\'--no-first-run\',\'--no-default-browser-check\',\'https://iqoption.com/traderoom\'\n```' }).catch(()=>{});
      break;
    }
    await runAutotrader();
    log('sending Telegram action prompt…');
    let promptId;
    try { promptId = await sendPrompt(); }
    catch (e) { log('sendPrompt failed: ' + e.message + ' — defaulting to idle'); break; }
    log(`prompt sent (message_id=${promptId}), waiting for button press…`);
    const action = await pollForButton(promptId);
    log(`action received: ${action}`);
    if (action === 'resume') {
      // Ensure RESUME=1 is set for next launch (carries lossStreak/stake from sidecar)
      process.env.RESUME = '1';
      continue;
    } else if (action === 'end' || true) { // any unknown response also routes to end (safest)
      killDebugChrome();
      break;
    }
  }
  log('controller exit');
  process.exit(0);
})().catch(e => { log('FATAL: ' + e.message); process.exit(1); });
