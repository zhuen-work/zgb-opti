// Read-only: confirm which candle SIZES (periods) are streaming, per asset. size=60 => 1-min feed (what the strategy needs).
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 2434:'USD/VND', 2186:'USD/ARS', 2188:'USD/DOP', 1978:'SOL/USD' };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c=>c.pages()).find(p=>/traderoom/i.test(p.url()));
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const seen = {};   // active_id -> {size -> count}
  client.on('Network.webSocketFrameReceived', e => {
    const pl=e.response&&e.response.payloadData; if(typeof pl!=='string') return; let p; try{p=JSON.parse(pl);}catch{return;}
    if (p.name==='candle-generated' && p.msg) { const a=p.msg.active_id, s=p.msg.size; (seen[a]=seen[a]||{})[s]=(seen[a][s]||0)+1; }
  });
  console.log('listening 12s for candle-generated frames...');
  await new Promise(r=>setTimeout(r,12000));
  const ids = Object.keys(seen);
  if (!ids.length) { console.log('NO candle-generated frames seen'); process.exit(0); }
  for (const a of ids) {
    const sizes = Object.entries(seen[a]).map(([s,c])=>`size ${s}:${c}`).join('  ');
    console.log(`active_id ${a} (${ASSETS[a]||'?'}): ${sizes}`);
  }
  console.log('\n(size 60 = 1-minute candles = strategy feed)');
  process.exit(0);
})().catch(e=>{ console.error('ERROR:', e.message); process.exit(1); });
