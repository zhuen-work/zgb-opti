// Maximum-coverage sniffer: log EVERY WS frame (sent + received, no filter, no reload).
// Used to find UI-state-clearing frames that the narrower sniff-all.js excluded.
// Writes to logs/sniff-everything.log. Records timestamp so you can correlate against your click.
//
// Env:
//   SNIFF_SECONDS    seconds to capture (default 30)
const { chromium } = require('playwright-core');
const fs = require('fs');
const LOG = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\sniff-everything.log';
const SECONDS = Number(process.env.SNIFF_SECONDS || 30);
const SENS = /ssid|token|session|password|cookie|secret|auth|key/i;
const redact = o => Array.isArray(o) ? o.map(redact)
  : (o && typeof o === 'object') ? Object.fromEntries(Object.keys(o).map(k => [k, SENS.test(k) ? '«R»' : redact(o[k])])) : o;

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { fs.appendFileSync(LOG, 'no traderoom\n'); process.exit(1); }
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  try { fs.writeFileSync(LOG, ''); } catch (_) {}
  fs.appendFileSync(LOG, `--- sniff-everything (${SECONDS}s, NO FILTER) ${new Date().toISOString()} ---\n`);

  const log = (dir, p) => {
    const outer = p.name || '';
    const inner = (p.msg && p.msg.name) || (p.microserviceName || '');
    const req = p.request_id || '';
    const sample = JSON.stringify(redact(p)).slice(0, 500);
    fs.appendFileSync(LOG, `${new Date().toISOString()} [${dir}] ${outer} → ${inner}  req=${req}\n   ${sample}\n`);
  };

  client.on('Network.webSocketFrameSent', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    log('SENT', p);
  });
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    log('RECV', p);
  });

  console.log(`armed for ${SECONDS}s — click + now`);
  setTimeout(() => {
    fs.appendFileSync(LOG, `--- closed ${new Date().toISOString()} ---\n`);
    process.exit(0);
  }, SECONDS * 1000);
})().catch(e => { try { fs.appendFileSync(LOG, 'ERR ' + e.message + '\n'); } catch (_) {} ; process.exit(1); });
