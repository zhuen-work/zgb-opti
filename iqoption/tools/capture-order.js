const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  // CDP Network domain captures frames on the EXISTING socket (no reload needed)
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const SENS = /ssid|token|session|password|cookie|secret/i;
  const redact = o => Array.isArray(o) ? o.map(redact)
    : (o && typeof o === 'object') ? Object.fromEntries(Object.keys(o).map(k => [k, SENS.test(k) ? '«R»' : redact(o[k])])) : o;
  let got = false;
  client.on('Network.webSocketFrameSent', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    if (/open[-_]?(option|digital|blitz|turbo)|place.*option/i.test(pl)) {
      let s; try { s = JSON.stringify(redact(JSON.parse(pl))); } catch { s = pl; }
      console.log('SENT-ORDER: ' + s);
      if (!got) { got = true; setTimeout(() => process.exit(0), 7000); }   // grab the placement reply too
    }
  });
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string' || !got) return;
    if (/position-changed|positions|order-changed|digital-option|option-opened/i.test(pl)) {
      let p; try { p = JSON.parse(pl); } catch { return; }
      console.log('RECV ' + (p.name || p.microserviceName) + ': ' + JSON.stringify(redact(p)).slice(0, 700));
    }
  });
  console.log('CAPTURE ARMED (no reload). Place ONE $1.28 trade now (HIGHER or LOWER).');
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
