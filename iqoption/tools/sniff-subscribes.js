// Read-only: capture SENT WS frames that subscribe to the live feeds the bot cares about.
// Trigger fresh subscribes by adding/closing a chart, or by reloading the page.
const { chromium } = require('playwright-core');
const fs = require('fs');
const LOG = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\sniff-subscribes.log';
const SENS = /ssid|token|session|password|cookie|secret/i;
const redact = o => Array.isArray(o) ? o.map(redact)
  : (o && typeof o === 'object') ? Object.fromEntries(Object.keys(o).map(k => [k, SENS.test(k) ? '«R»' : redact(o[k])])) : o;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { fs.appendFileSync(LOG, 'no traderoom\n'); process.exit(1); }
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  fs.appendFileSync(LOG, '--- sniff started ' + new Date().toISOString() + ' ---\n');
  const seen = new Set();
  client.on('Network.webSocketFrameSent', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    const outer = p.name || '';
    const inner = (p.msg && p.msg.name) || '';
    // only subscribes / requests for the feeds the bot needs
    if (!/subscribeMessage|unsubscribeMessage/.test(outer)) return;
    if (!/candle|price|instrument|quote|digital-option/i.test(inner)) return;
    const key = outer + '|' + inner + '|' + JSON.stringify(p.msg).slice(0, 150);
    if (seen.has(key)) return; seen.add(key);
    fs.appendFileSync(LOG, new Date().toISOString() + ' ' + outer + ' ' + inner + ': ' + JSON.stringify(redact(p)) + '\n');
  });
  // hold open
  setInterval(() => {}, 60000);
})().catch(e => { try { fs.appendFileSync(LOG, 'ERR ' + e.message + '\n'); } catch (_) {} ; process.exit(1); });
