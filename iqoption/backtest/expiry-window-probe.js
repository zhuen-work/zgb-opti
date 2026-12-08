// Passive probe: tracks each asset's latest digital-option instrument expiry (parsed from the price frame symbol, exactly
// like the bot's instrumentExpirySec) and, every second, prints (expiry - now) per asset — flagging the LEAD moment
// (last ~2s before each minute close, when the bot evaluates recovery). The bot deems an asset tradeable only when
// (expiry - now) > 35. If assets routinely show <=35 at the LEAD moment, that's why recovery re-entry keeps deferring.
// Read-only; attaches a 2nd CDP session, sends nothing, places nothing.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAU', 1973:'US30', 1978:'SOL', 2048:'AUS200', 2434:'VND', 2045:'FR40', 1941:'ETH', 2186:'ARS', 2188:'DOP' };
const WINDOW_MS = Number(process.env.PROBE_MS || 80000);
const parseExp = sym => { if (!sym) return 0; const m = sym.match(/A(\d{8})D(\d{6})T1M/); if (!m) return 0; const d=m[1],t=m[2]; return Date.UTC(+d.slice(0,4),+d.slice(4,6)-1,+d.slice(6,8),+t.slice(0,2),+t.slice(2,4),+t.slice(4,6))/1000; };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const exp = {}, seenAt = {};   // asset_id -> latest parsed expiry sec, and wall-clock receipt
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData;
    if (typeof pl !== 'string' || !pl.includes('digital-option-client-price-generated')) return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name !== 'digital-option-client-price-generated' || !p.msg) return;
    const id = p.msg.asset_id; if (!ASSETS[id]) return;
    const sym = p.msg.prices && p.msg.prices[0] && p.msg.prices[0].call && p.msg.prices[0].call.symbol;
    const ex = parseExp(sym); if (ex) { exp[id] = ex; seenAt[id] = Date.now(); }
  });
  console.log('probing instrument-expiry headroom per asset (>35s = tradeable). LEAD = last 2s before close.\n');
  const end = Date.now() + WINDOW_MS;
  const ids = Object.keys(ASSETS);
  let lastSec = -1;
  const iv = setInterval(() => {
    const nowMs = Date.now(), nowSec = Math.floor(nowMs / 1000);
    if (nowSec === lastSec) return; lastSec = nowSec;
    const toClose = 60 - (nowSec % 60);                 // seconds until this minute closes
    const lead = toClose <= 2 || toClose === 60;        // bot's recovery eval window
    const cells = ids.map(id => {
      const head = exp[id] ? Math.round(exp[id] - nowSec) : null;       // expiry headroom (s)
      const age = seenAt[id] ? ((nowMs - seenAt[id]) / 1000).toFixed(0) : '∞'; // quote age (s)
      const ok = head != null && head > 35 && (nowMs - (seenAt[id]||0)) <= 5000;
      return `${ASSETS[id]}:${head==null?'--':head}${ok?'':'✗'}`;
    }).join(' ');
    console.log(`${lead ? '►LEAD' : '     '} -${String(toClose).padStart(2)}s | ${cells}`);
    if (Date.now() >= end) { clearInterval(iv); console.log('\n(✗ = not tradeable: headroom<=35s OR quote>5s old. ►LEAD rows are the recovery eval moment.)'); process.exit(0); }
  }, 250);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
