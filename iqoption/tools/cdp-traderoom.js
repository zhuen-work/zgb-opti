const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /iqoption|traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  console.log('start URL:', page.url());
  if (!/traderoom/i.test(page.url())) {
    await page.goto('https://iqoption.com/traderoom', { waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => console.log('goto warn:', e.message));
  }
  // wait for the canvas trade room to boot
  await page.waitForFunction(() => document.querySelectorAll('canvas').length > 0, { timeout: 45000 }).catch(() => console.log('no canvas after wait'));
  await sleep(4000);
  const info = await page.evaluate(() => ({
    url: location.href,
    bodyTextLen: document.body ? document.body.innerText.length : -1,
    canvasCount: document.querySelectorAll('canvas').length,
    vw: window.innerWidth, vh: window.innerHeight, dpr: window.devicePixelRatio,
    bodyTextSample: document.body ? document.body.innerText.slice(0, 400) : '',
  })).catch(e => ({ err: e.message }));
  console.log('INFO:', JSON.stringify(info, null, 2));
  await page.screenshot({ path: 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\traderoom.png', timeout: 60000 });
  console.log('screenshot OK');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
