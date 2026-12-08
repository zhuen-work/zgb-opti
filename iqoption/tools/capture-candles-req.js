// Capture the SENT get-candles request format (sniff frames sent during a reload).
const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const SENS = /ssid|token|session|password|cookie/i;
const redact = o => Array.isArray(o)?o.map(redact):(o&&typeof o==='object')?Object.fromEntries(Object.keys(o).map(k=>[k,SENS.test(k)?'«R»':redact(o[k])])):o;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const seen = new Set();
  client.on('Network.webSocketFrameSent', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl!=='string') return;
    if (/candle/i.test(pl)) { let p; try{p=JSON.parse(pl);}catch{ if(!seen.has(pl)){seen.add(pl);console.log('RAW:',pl.slice(0,300));} return; }
      const key=(p.msg&&p.msg.name)||p.name; if(!seen.has(key)){ seen.add(key); console.log('SENT-CANDLES-REQ:', JSON.stringify(redact(p))); } }
  });
  console.log('reloading to trigger candle requests...');
  await page.reload({ waitUntil:'domcontentloaded', timeout:60000 }).catch(e=>console.log('warn '+e.message));
  await sleep(15000);
  console.log('done');
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
