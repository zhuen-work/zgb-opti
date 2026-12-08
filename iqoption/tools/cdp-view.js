const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222');
  const pages = b.contexts().flatMap(c => c.pages());
  console.log('PAGES:', pages.map(p => p.url()));
  const page = pages.find(p => /iqoption|traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  console.log('URL:', page.url(), '| Title:', await page.title());
  const info = await page.evaluate(() => ({
    bodyTextLen: document.body ? document.body.innerText.length : -1,
    bodyTextSample: document.body ? document.body.innerText.slice(0, 600) : '',
    canvasCount: document.querySelectorAll('canvas').length,
    vw: window.innerWidth, vh: window.innerHeight, dpr: window.devicePixelRatio,
  })).catch(e => ({ err: e.message }));
  console.log('INFO:', JSON.stringify(info, null, 2));
  await page.screenshot({ path: 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\traderoom.png' });
  console.log('screenshot -> C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\traderoom.png');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
