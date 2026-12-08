const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  console.log('clicking US 500 HIGHER at (929,364)...');
  await page.mouse.click(929, 364);
  await sleep(2500);
  await page.screenshot({ path: 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\after-click.png', clip: { x: 820, y: 140, width: 260, height: 440 } });
  console.log('post-click clip saved');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
