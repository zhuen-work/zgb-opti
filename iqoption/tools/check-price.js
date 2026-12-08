// Read-only: report per-asset PRICE-feed freshness (the feed the placement freshness-guard checks).
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 2434:'USD/VND', 2186:'USD/ARS', 2188:'USD/DOP', 1978:'SOL/USD', 76:'EURUSD', 1857:'?', 2270:'?', 2431:'?' };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c=>c.pages()).find(p=>/traderoom/i.test(p.url()));
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const last = {}; let serverMs=null;
  client.on('Network.webSocketFrameReceived', e => {
    const pl=e.response&&e.response.payloadData; if(typeof pl!=='string') return; let p; try{p=JSON.parse(pl);}catch{return;}
    if (p.name==='timeSync') serverMs=p.msg;
    if (p.name==='digital-option-client-price-generated' && p.msg) last[p.msg.asset_id]=Number(p.msg.quote_time)/1e9;
  });
  console.log('listening 9s for price frames...');
  await new Promise(r=>setTimeout(r,9000));
  const nowSec=(serverMs||Date.now())/1000;
  const ids=Object.keys(last);
  if(!ids.length){ console.log('NO price frames seen at all (all stale)'); process.exit(0); }
  for (const a of ids){ const age=(nowSec-last[a]).toFixed(1); console.log(`${(ASSETS[a]||a).padEnd(8)} price age ${age}s  ${age<10?'FRESH (tradeable)':'stale (skipped)'}`); }
  process.exit(0);
})().catch(e=>{ console.error('ERROR:', e.message); process.exit(1); });
