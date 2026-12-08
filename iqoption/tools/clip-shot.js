const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  // clip around the US 500 (top-left) trade panel
  await page.screenshot({ path: 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\clip.png', clip: { x: 820, y: 140, width: 260, height: 440 } });
  console.log('clip saved: origin(820,140) size 260x440');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
