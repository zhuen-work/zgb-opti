// One-shot Telegram pusher for outer-loop events (rest/maintenance) so the user can track auto-loop
// state between autotrader iterations.
//
// Reads token + chat_id from (in priority order):
//   1. env var IQOPTION_TG_ENV (full path to .env file)
//   2. <repo>/iqoption/../../config/telegram.env (portable layout: E:\portable\config\telegram.env)
//   3. ~/.claude/channels/telegram/.env (legacy original install)
//
// Usage:  node tools/tg-push.js "your message here"
const fs = require('fs');
const https = require('https');
const os = require('os');
const path = require('path');

const text = process.argv.slice(2).join(' ');
if (!text) { console.error('usage: node tools/tg-push.js "message"'); process.exit(2); }

const envCandidates = [
  process.env.IQOPTION_TG_ENV,
  path.join(__dirname, '..', '..', '..', '..', 'config', 'telegram.env'),  // portable layout: <portable>/config/telegram.env
  path.join(os.homedir(), '.claude', 'channels', 'telegram', '.env'),       // legacy install location
].filter(Boolean);

let envText = null;
for (const p of envCandidates) {
  try { envText = fs.readFileSync(p, 'utf8'); break; } catch (_) {}
}
if (!envText) { console.error('No telegram env found in any of:', envCandidates); process.exit(1); }

const tok = (envText.match(/TELEGRAM_BOT_TOKEN=(.+)/) || [])[1]?.trim();
const cid = (envText.match(/TELEGRAM_CHAT_ID=(.+)/) || [])[1]?.trim();
if (!tok || !cid) { console.error('missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID'); process.exit(1); }

const data = JSON.stringify({ chat_id: cid, text });
const req = https.request({
  hostname: 'api.telegram.org',
  path: `/bot${tok}/sendMessage`,
  method: 'POST',
  headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) },
  timeout: 5000,
}, res => { res.on('data', () => {}); res.on('end', () => { console.log('sent'); process.exit(0); }); });
req.on('timeout', () => { req.destroy(new Error('timeout')); process.exit(1); });
req.on('error', e => { console.error('send failed:', e.message); process.exit(1); });
req.write(data); req.end();
