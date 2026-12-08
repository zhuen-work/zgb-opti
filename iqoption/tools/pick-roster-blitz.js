// Pick the top-N Blitz OTC actives by LIVE payout and write them to logs/roster-blitz.json ({id:name}).
// Blitz payout = 100 - commission from get-initialization-data (msg.blitz.actives). Runs WARM (Chrome/CDP up) during
// the inter-session pause so the roster is re-ranked to the current highest-paying ≥PAYFLOOR OTC actives. (user 2026-07-07)
const { chromium } = require('playwright-core');
const fs = require('fs');
const path = require('path');
const N = Number(process.env.ROSTER_N || 20);
const PAYFLOOR = Number(process.env.ROSTER_PAYFLOOR || 0.87);
const PAYMAX = Number(process.env.ROSTER_PAYMAX || 0.96);
const OUT = process.env.ROSTER_FILE || path.join(__dirname, '..', 'logs', 'roster-blitz.json');
const BLOCK = new Set((process.env.BLOCKLIST || '2439').split(',').map(Number).filter(Boolean));  // USD/BDT 2439 blocked by default
const clean = n => String(n).replace(/^front\./, '');   // "front.OpenAI-OTC" -> "OpenAI-OTC"
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let rows = null;
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name === 'initialization-data' && p.msg && p.msg.blitz && p.msg.blitz.actives) {
      const acts = p.msg.blitz.actives;
      rows = Object.entries(acts).map(([id, a]) => ({ id: Number(id), name: clean(a.name || a.ticker || ('asset-' + id)),
        enabled: a.enabled !== false, pay: (a.option && a.option.profit && a.option.profit.commission != null) ? (100 - a.option.profit.commission) / 100 : null }))
        .filter(r => r.enabled && r.pay != null);
    }
  });
  // hook + send are page.evaluate calls that throw "execution context destroyed" if the traderoom navigates/reloads
  // mid-run. Re-hook every iteration (idempotent) and swallow those transient errors so a reload doesn't kill the re-rank.
  // The autotrader leaves window.__iqsock (a live, open traderoom socket) in the PAGE — it persists after the node
  // process exits, so during the inter-session PAUSE (bot down) we can send through it directly. Fall back to our own
  // WebSocket.prototype.send hook (window.__prsock) for a truly cold Chrome where the bot never ran.
  const hook = () => page.evaluate(() => { if (!window.__pr) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__prsock = this; } catch (e) {} return O.call(this, d); }; window.__pr = true; } }).catch(() => {});
  const send = o => page.evaluate(x => { const s = window.__iqsock || window.__prsock; if (s && s.readyState === 1) { s.send(JSON.stringify(x)); return true; } return false; }, o).catch(() => false);
  await hook();
  let rid = 0;
  // Listen up to ~35s: catches either our own get-initialization-data reply (works during the pause when the bot is
  // down) OR the running bot's own requestBlitzInit cycle (fires every 30s) — whichever lands first.
  for (let t = 0; t < 35 && !rows; t++) { await hook(); await send({ name: 'sendMessage', request_id: 'binit' + (++rid), msg: { name: 'get-initialization-data', version: '3.0', body: {} } }); await new Promise(r => setTimeout(r, 1000)); }
  if (!rows || !rows.length) { console.error('pick-roster-blitz: no blitz initialization-data received — NOT writing (keeping existing roster)'); process.exit(2); }
  const qual = rows.filter(r => r.pay >= PAYFLOOR && r.pay <= PAYMAX && !BLOCK.has(r.id)).sort((a, b) => b.pay - a.pay).slice(0, N);
  if (qual.length < Math.min(N, 8)) { console.error(`pick-roster-blitz: only ${qual.length} qualified (>=${PAYFLOOR}) — NOT writing, keeping existing roster`); process.exit(2); }
  const roster = {}; for (const r of qual) roster[r.id] = r.name;
  fs.writeFileSync(OUT, JSON.stringify(roster, null, 2));
  console.log(`pick-roster-blitz: wrote ${qual.length} assets to ${OUT} (payout>=${PAYFLOOR}, top ${N}):`);
  console.log('  ' + qual.map(r => `${r.name} ${(r.pay * 100).toFixed(0)}%`).join(', '));
  process.exit(0);
})().catch(e => { console.error('pick-roster-blitz ERROR:', e.message); process.exit(1); });
