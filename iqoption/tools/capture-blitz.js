// Capture the Blitz product WS protocol (user 2026-07-03): arm a frame sniffer, then place ONE manual
// Blitz 2-min min-stake trade. Logs (a) the SENT placement frame, (b) any instrument/subscribe frames
// mentioning blitz/binary/turbo, and (c) RECV settlement frames for ~150s so the 2-min expiry event is caught.
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const SENS = /ssid|token|session|password|cookie|secret|authtoken/i;
  const redact = o => Array.isArray(o) ? o.map(redact)
    : (o && typeof o === 'object') ? Object.fromEntries(Object.keys(o).map(k => [k, SENS.test(k) ? '«R»' : redact(o[k])])) : o;
  const stamp = () => new Date(Date.now() + 8*3600*1000).toISOString().slice(11,19) + ' MYT';
  let placedAt = 0;
  // outgoing: catch the placement + any blitz/binary instrument subscription/init the client sends
  client.on('Network.webSocketFrameSent', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    if (/open[-_]?option|place.*option|blitz|turbo|binary-options|instrument.*type|get-instruments|initialization/i.test(pl)) {
      let s; try { s = JSON.stringify(redact(JSON.parse(pl))); } catch { s = pl; }
      const isPlace = /open[-_]?option|place.*option/i.test(pl);
      console.log(`\n[${stamp()}] SENT${isPlace?'-PLACE':''}: ${s.slice(0, 1200)}`);
      if (isPlace && !placedAt) { placedAt = Date.now(); console.log(`\n>>> placement captured — now listening 150s for settlement...\n`); setTimeout(() => { console.log('\n=== capture window closed ==='); process.exit(0); }, 150000); }
    }
  });
  // incoming: settlement / position lifecycle for blitz/binary/turbo
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    if (/position-changed|positions|order-changed|option-opened|option-closed|blitz|turbo|binary-options|expired|instrument.*type/i.test(pl)) {
      let p; try { p = JSON.parse(pl); } catch { return; }
      const nm = p.name || p.microserviceName || '?';
      // skip noisy candle/price feeds
      if (/candle|price-generated|balances|user-profile|heartbeat|timeSync/i.test(nm)) return;
      console.log(`[${stamp()}] RECV ${nm}: ${JSON.stringify(redact(p)).slice(0, 900)}`);
    }
  });
  console.log(`[${stamp()}] CAPTURE ARMED (no reload).`);
  console.log('  1) Click the Blitz tab, pick an asset, set expiry = 2 min.');
  console.log('  2) Set the smallest stake (~$1) and place ONE trade (HIGHER or LOWER).');
  console.log('  Will auto-exit 150s after the placement frame is seen (catches the 2-min settlement).');
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
