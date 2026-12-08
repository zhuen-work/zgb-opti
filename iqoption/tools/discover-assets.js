// Discover live assets via CDP Network domain on the EXISTING socket (no reload).
const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const live = {}, priceAssets = {};
  let candlesSample = null, candlesHasId = false;
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name === 'candle-generated' && p.msg && p.msg.size === 60) {
      const m = p.msg; (live[m.active_id] = live[m.active_id] || { n: 0 }); live[m.active_id].close = m.close; live[m.active_id].n++;
    }
    if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles) && !candlesSample) {
      candlesSample = JSON.stringify(p.msg).slice(0, 300);
      candlesHasId = /"asset_id"|"active_id"/.test(JSON.stringify(p.msg));
    }
    if (p.name === 'digital-option-client-price-generated' && p.msg && p.msg.asset_id && p.msg.prices && p.msg.prices[0]) {
      priceAssets[p.msg.asset_id] = Number(p.msg.prices[0].strike);
    }
  });
  console.log('listening on existing socket for 20s (no reload)...');
  await sleep(20000);
  console.log('\n=== LIVE active_ids (candle-generated size 60) ===');
  const ids = Object.keys(live).sort((a,b)=>live[b].n-live[a].n);
  for (const id of ids) console.log(`  active_id=${id}  close=${live[id].close}  frames=${live[id].n}`);
  console.log('count:', ids.length);
  console.log('\n=== asset_ids in price feed (id -> ~strike) ===');
  for (const id of Object.keys(priceAssets)) console.log(`  asset_id=${id}  ~${priceAssets[id]}`);
  console.log('\ncandles tagged with asset_id/active_id?', candlesHasId, '| sample:', candlesSample);
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
