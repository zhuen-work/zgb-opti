const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const SENSITIVE = /ssid|token|session|password|auth|cookie|secret|\bkey\b/i;
const redact = o => Array.isArray(o) ? o.map(redact)
  : (o && typeof o === 'object')
    ? Object.fromEntries(Object.keys(o).map(k => [k, SENSITIVE.test(k) ? '«REDACTED»' : redact(o[k])]))
    : o;
const INTERESTING = /candle|quote|price|instrument|first-candles|tradable|underlying|initialization-data/i;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  const all = new Map();          // type -> {dir,count}
  const samples = new Map();      // interesting type -> first full-ish sample
  const handle = dir => f => {
    if (typeof f.payload !== 'string') return;
    let type = '(non-json)', parsed = null;
    try { parsed = JSON.parse(f.payload); type = parsed.name || parsed.microserviceName || Object.keys(parsed)[0]; } catch {}
    const key = dir+' '+type;
    if (!all.has(key)) all.set(key, { dir, type, count: 0 });
    all.get(key).count++;
    if (parsed && INTERESTING.test(type) && !samples.has(type)) {
      samples.set(type, JSON.stringify(redact(parsed)).slice(0, 700));
    }
  };
  page.on('websocket', ws => { ws.on('framesent', handle('SENT')); ws.on('framereceived', handle('RECV')); });
  console.log('reloading then watching 45s for chart/candle subscription...');
  await page.reload({ waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => console.log('reload warn:', e.message));
  await sleep(45000);
  console.log('\n=== ALL FRAME TYPES (count) ===');
  for (const r of [...all.values()].sort((a,b)=>b.count-a.count))
    console.log(`[${r.dir}] ${r.type} x${r.count}`);
  console.log('\n=== PRICE/CANDLE/INSTRUMENT SAMPLES ===');
  if (samples.size === 0) console.log('(none captured — chart may not be pushing, or names differ)');
  for (const [t, s] of samples) console.log(`\n# ${t}\n  ${s}`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
