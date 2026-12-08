const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 90000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /iqoption|traderoom/i.test(p.url())) || pages[0];
  console.log('URL:', page.url());
  await page.screenshot({ path: 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\traderoom.png', timeout: 60000 });
  console.log('screenshot OK');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
