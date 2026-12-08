const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];

  // Hook WebSocket BEFORE the app creates it (runs on next navigation)
  await page.addInitScript(() => {
    const O = window.WebSocket;
    window.__iqsocks = [];
    function W(...a) {
      const ws = new O(...a);
      try { if (/iqoption|quadcode|echo\/websocket/i.test(String(a[0] || ''))) window.__iqsocks.push(ws); } catch (e) {}
      return ws;
    }
    W.prototype = O.prototype;
    W.CONNECTING = O.CONNECTING; W.OPEN = O.OPEN; W.CLOSING = O.CLOSING; W.CLOSED = O.CLOSED;
    window.WebSocket = W;
  });

  let lastPrice1971 = null, placedReply = null, dumped = false;
  page.on('websocket', ws => {
    ws.on('framereceived', f => {
      if (typeof f.payload !== 'string') return;
      let p; try { p = JSON.parse(f.payload); } catch { return; }
      if (p.name === 'digital-option-client-price-generated' && p.msg && p.msg.asset_id === 1971) {
        lastPrice1971 = p.msg;
        if (!dumped) { dumped = true; console.log('PRICEDUMP-1971: ' + JSON.stringify(p.msg).slice(0, 1800)); }
      }
      if (p.name === 'digital-option-placed') { placedReply = p; console.log('PLACED-REPLY: ' + JSON.stringify(p)); }
      if (p.status && p.status >= 4000) console.log('ERR-STATUS: ' + JSON.stringify(p).slice(0, 300));
    });
  });

  console.log('reloading with socket hook...');
  await page.reload({ waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => console.log('reload warn ' + e.message));
  await sleep(12000);

  if (!lastPrice1971) { console.log('NO 1971 PRICE FEED'); process.exit(1); }
  const sym = lastPrice1971.prices[0].call.symbol;          // do1971A...T1MC7593F24322
  const prefix = sym.slice(0, sym.indexOf('T1M') + 3);      // ...T1M
  const instrument_id = prefix + 'CSPT';                    // HIGHER spot
  const order = {
    name: 'sendMessage', request_id: 'ai_1',
    msg: { name: 'digital-options.place-digital-option', version: '3.0',
      body: { user_balance_id: 582558650, instrument_id, amount: '1.28', instrument_index: lastPrice1971.instrument_index, asset_id: 1971 } }
  };
  console.log('sock readyStates: ' + JSON.stringify(await page.evaluate(() => (window.__iqsocks || []).map(s => s.readyState))));
  console.log('SENDING: ' + JSON.stringify(order));
  const res = await page.evaluate((o) => {
    const socks = (window.__iqsocks || []).filter(s => s.readyState === 1);
    if (!socks.length) return 'NO-OPEN-SOCK';
    socks[socks.length - 1].send(JSON.stringify(o));
    return 'SENT-OK (open socks=' + socks.length + ')';
  }, order);
  console.log('evaluate -> ' + res);
  await sleep(6000);
  console.log(placedReply ? 'RESULT: INJECTION WORKS' : 'RESULT: NO PLACED REPLY');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
