// Passive sniffer: attaches a SECOND CDP session to the running traderoom page and logs OUTBOUND WS frames
// (Network.webSocketFrameSent) related to digital-option price subscriptions. Read-only — sends nothing, places
// nothing, does not touch the live bot. Goal: capture the exact subscribe message that triggers the inbound
// `digital-option-client-price-generated` stream, so the autotrader can re-send it on a keepalive heartbeat.
const { chromium } = require('playwright-core');
const WINDOW_MS = Number(process.env.SNIFF_MS || 95000);
const KEYWORDS = /digital|subscribe|price-generated|instruments|client-price|portfolio\.subscribe/i;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  console.log('attached to:', page.url());
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const seen = new Map();   // normalized-shape -> {count, sample, firstName}
  let total = 0, matched = 0;
  client.on('Network.webSocketFrameSent', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string') return;
    total++;
    if (!KEYWORDS.test(pl)) return;
    matched++;
    let p; try { p = JSON.parse(pl); } catch { return; }
    // normalize: drop volatile ids/timestamps so identical-shaped subscribes collapse to one key
    const norm = JSON.stringify(p, (k, v) => (k === 'request_id' || k === 'local_time' || k === 'to' || k === 'time') ? '<v>' : v);
    const name = p && p.name;
    const inner = p && p.msg && p.msg.name;
    const key = `${name} / ${inner}`;
    if (!seen.has(norm)) seen.set(norm, { count: 0, sample: pl, name: key });
    seen.get(norm).count++;
  });
  console.log(`sniffing outbound WS for ${WINDOW_MS / 1000}s...`);
  await new Promise(r => setTimeout(r, WINDOW_MS));
  console.log(`\n=== outbound frames: ${total} total, ${matched} matched keyword ===`);
  console.log(`=== ${seen.size} distinct subscribe-ish shapes ===\n`);
  const rows = [...seen.values()].sort((a, b) => b.count - a.count);
  for (const r of rows) {
    console.log(`\n[${r.count}×] ${r.name}`);
    console.log(r.sample.length > 1200 ? r.sample.slice(0, 1200) + ' …(truncated)' : r.sample);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
