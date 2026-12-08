const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const SENSITIVE = /ssid|token|session|password|auth|cookie|secret|key/i;
const redact = o => Array.isArray(o) ? o.map(redact)
  : (o && typeof o === 'object')
    ? Object.fromEntries(Object.keys(o).map(k => [k, SENSITIVE.test(k) ? '«REDACTED»' : redact(o[k])]))
    : (typeof o === 'string' && o.length > 60 ? o.slice(0,60)+'…' : o);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /iqoption|traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  const seen = new Map(), sockets = new Set();
  const handle = dir => f => {
    if (typeof f.payload !== 'string') return;
    let type = '(non-json)', parsed = null;
    try { parsed = JSON.parse(f.payload); type = parsed.name || parsed.microserviceName || Object.keys(parsed)[0]; } catch {}
    const key = dir+' '+type;
    if (!seen.has(key)) seen.set(key, { dir, type, count: 0,
      sample: parsed ? JSON.stringify(redact(parsed)).slice(0,300) : f.payload.slice(0,100) });
    seen.get(key).count++;
  };
  page.on('websocket', ws => { sockets.add(ws.url());
    ws.on('framesent', handle('SENT')); ws.on('framereceived', handle('RECV')); });
  console.log('reloading to capture handshake...');
  await page.reload({ waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => console.log('reload warn:', e.message));
  await sleep(20000);
  console.log('\nSOCKETS:', [...sockets], '\n');
  console.log('=== FRAME TYPES (sorted by count) ===');
  for (const r of [...seen.values()].sort((a,b)=>b.count-a.count))
    console.log(`[${r.dir}] ${r.type} x${r.count}\n   ${r.sample}\n`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
