// Reload the IQ Option traderoom page via CDP. Use before launching a new autotrader session for
// a clean WebSocket connection + fresh DOM state.
//
// Usage: node tools/refresh-page.js
const { chromium } = require('playwright-core');

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 10000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { console.error('no traderoom page found'); process.exit(1); }
  await page.reload({ waitUntil: 'domcontentloaded', timeout: 30000 });
  // Wait a few more seconds for WebSocket to reconnect & feeds to start flowing
  await new Promise(r => setTimeout(r, 6000));
  console.log('traderoom refreshed:', page.url());
  await b.close();
})().catch(e => { console.error('refresh failed:', e.message); process.exit(1); });
