// Hard-reload the IQ Option traderoom via CDP — uses goto instead of reload (works when reload
// times out due to renderer hang). Falls back to about:blank → traderoom round-trip if direct goto fails.
const { chromium } = require('playwright-core');

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 10000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /iqoption|traderoom/i.test(p.url()));
  if (!page) { console.error('no traderoom page found'); process.exit(1); }
  console.log('current url:', page.url());
  try {
    console.log('attempt 1: page.goto(traderoom, waitUntil=commit)');
    await page.goto('https://iqoption.com/traderoom', { waitUntil: 'commit', timeout: 15000 });
    console.log('goto commit ok');
  } catch (e) {
    console.log('attempt 1 failed:', e.message);
    try {
      console.log('attempt 2: about:blank → traderoom');
      await page.goto('about:blank', { waitUntil: 'commit', timeout: 10000 });
      await new Promise(r => setTimeout(r, 1500));
      await page.goto('https://iqoption.com/traderoom', { waitUntil: 'commit', timeout: 15000 });
      console.log('attempt 2 ok');
    } catch (e2) {
      console.error('attempt 2 also failed:', e2.message);
      process.exit(1);
    }
  }
  await new Promise(r => setTimeout(r, 8000));
  console.log('settled url:', page.url());
  await b.close();
})().catch(e => { console.error('hard-reload error:', e.message); process.exit(1); });
