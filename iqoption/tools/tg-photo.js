// One-shot Telegram photo pusher — sends an image file via sendPhoto (multipart/form-data).
// Reuses the same token/chat_id resolution as tg-push.js.
//   Usage:  node tools/tg-photo.js <image-path> ["optional caption"]
const fs = require('fs');
const https = require('https');
const os = require('os');
const path = require('path');

const imgPath = process.argv[2];
const caption = process.argv.slice(3).join(' ');
if (!imgPath) { console.error('usage: node tools/tg-photo.js <image-path> ["caption"]'); process.exit(2); }
let img;
try { img = fs.readFileSync(imgPath); } catch (e) { console.error('cannot read image:', imgPath, e.message); process.exit(1); }

const envCandidates = [
  process.env.IQOPTION_TG_ENV,
  path.join(__dirname, '..', '..', '..', '..', 'config', 'telegram.env'),
  path.join(os.homedir(), '.claude', 'channels', 'telegram', '.env'),
].filter(Boolean);
let envText = null;
for (const p of envCandidates) { try { envText = fs.readFileSync(p, 'utf8'); break; } catch (_) {} }
if (!envText) { console.error('No telegram env found in any of:', envCandidates); process.exit(1); }
const tok = (envText.match(/TELEGRAM_BOT_TOKEN=(.+)/) || [])[1]?.trim();
const cid = (envText.match(/TELEGRAM_CHAT_ID=(.+)/) || [])[1]?.trim();
if (!tok || !cid) { console.error('missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID'); process.exit(1); }

// build multipart/form-data
const boundary = '----tgphoto' + Buffer.from(String(img.length)).toString('hex').slice(0, 12);
const parts = [];
const field = (name, val) => {
  parts.push(Buffer.from(`--${boundary}\r\nContent-Disposition: form-data; name="${name}"\r\n\r\n${val}\r\n`));
};
field('chat_id', cid);
if (caption) field('caption', caption);
parts.push(Buffer.from(`--${boundary}\r\nContent-Disposition: form-data; name="photo"; filename="${path.basename(imgPath)}"\r\nContent-Type: image/png\r\n\r\n`));
parts.push(img);
parts.push(Buffer.from(`\r\n--${boundary}--\r\n`));
const body = Buffer.concat(parts);

const req = https.request({
  hostname: 'api.telegram.org',
  path: `/bot${tok}/sendPhoto`,
  method: 'POST',
  headers: { 'Content-Type': `multipart/form-data; boundary=${boundary}`, 'Content-Length': body.length },
  timeout: 15000,
}, res => {
  let out = ''; res.on('data', d => out += d);
  res.on('end', () => { if (res.statusCode === 200) { console.log('sent'); process.exit(0); } else { console.error('tg error', res.statusCode, out); process.exit(1); } });
});
req.on('timeout', () => { req.destroy(new Error('timeout')); process.exit(1); });
req.on('error', e => { console.error('send failed:', e.message); process.exit(1); });
req.write(body); req.end();
