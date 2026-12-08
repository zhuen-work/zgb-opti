// verify-data-fidelity: checks that the data/outcomes the LIVE bot acts on match what the BACKTESTS assume.
// Two independent layers (the bot and the backtests disagree at either point => every backtest conclusion is suspect):
//
//   LAYER 1 — CANDLE FIDELITY (default, standalone, ~6 min):
//     The live bot commits each candle's close from the streaming `candle-generated` feed (last tick before the candle
//     rolls). The backtests use the `candles` get-history response. Capture BOTH for the same minutes and diff close/OHLC.
//     Money-relevant metric: an "outcome flip" = a close difference large enough to change sign(close[t]-close[t-60]),
//     i.e. a binary settling on that candle would flip win<->loss. Zero flips => backtests trade the same numbers as live.
//     Also re-fetches history twice (now, and again after a delay) to check IQ doesn't REVISE closed candles after the fact.
//
//   LAYER 2 — SETTLEMENT FIDELITY (--settlement, runs PASSIVELY during a live session):
//     The real win/loss is IQ's `close_effect_amount` payout, NOT the candle move. The backtest assumes win == candle
//     moved your way (close[entry+60] vs close[entry]). For every real settled trade, compare IQ's actual payout outcome
//     to the candle-close-rule prediction. A mismatch = the trade settled against the candle (stale fill / settlement-price
//     divergence — the exact failure that wiped trades despite favorable charts). Writes logs/fidelity-settlements.jsonl.
//
// Read-only: hooks the WS to observe + sends get-candles (same as the backtests). Never places a trade.
const { chromium } = require('playwright-core');
const fs = require('fs'); const path = require('path');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const SETTLE = process.argv.includes('--settlement');
const WINDOW_MS = Number(process.env.WINDOW_MS || (SETTLE ? 3600000 : 360000));
const LOGS = path.join(__dirname, '..', 'logs');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const sgn = x => x > 0 ? 1 : x < 0 ? -1 : 0;

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');

  // live stream: replicate the bot's commit — record close at the moment a candle ROLLS (final streamed tick)
  const stream = {};  for (const id in ASSETS) stream[id] = new Map();   // from -> {c,o,h,l}
  const cur = {};
  // settlement capture
  const placed = {};  // order_id / asset -> {asset,dir,entryFrom,stake}  ; settlements collected
  const settlements = [];
  const reqMap = {}; const hist = {};  for (const id in ASSETS) hist[id] = new Map();
  let serverMs = Date.now();

  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return;
    let p; try { p = JSON.parse(pl); } catch { return; }
    const n = p.name;
    if (n === 'timeSync') { serverMs = p.msg; return; }
    if (n === 'candle-generated' && p.msg && p.msg.size === 60) {
      const m = p.msg, id = m.active_id; if (!stream[id]) return;
      const c = cur[id];
      if (c && m.from !== c.from && !stream[id].has(c.from)) stream[id].set(c.from, { c: c.close, o: c.open, h: c.max, l: c.min });
      cur[id] = { from: m.from, close: m.close, open: m.open, max: m.max, min: m.min };
      return;
    }
    if (n === 'candles' && p.msg && Array.isArray(p.msg.candles)) {
      const id = reqMap[p.request_id]; if (!id || !hist[id]) return;
      for (const c of p.msg.candles) if (c.to - c.from === 60) hist[id].set(c.from, { c: c.close, o: c.open, h: c.max, l: c.min });
      return;
    }
    // --- settlement layer ---
    if (n === 'digital-option-placed' && p.msg && p.msg.id) { placed[p.msg.id] = { t: serverMs }; return; }
    if (n === 'position-changed' && p.msg && p.msg.raw_event) {
      const r = p.msg.raw_event.digital_options_position_changed1; if (!r) return;
      const id = r.instrument_active_id;
      if (r.status === 'open' && id && stream[id]) {
        const c = cur[id]; // entry candle = the currently-forming candle at placement
        placed['pos' + r.id] = { asset: id, dir: (r.direction || '').toUpperCase() || null, entryFrom: c ? c.from : null, stake: Number(r.buy_amount || (r.buy_data && r.buy_data.amount) || 0) };
      }
      if (r.status === 'closed' && placed['pos' + r.id]) {
        const meta = placed['pos' + r.id]; const eff = Number(r.close_effect_amount), buy = Number(r.buy_amount) || meta.stake;
        settlements.push({ ...meta, eff, buy, posId: r.id, settleMs: serverMs });
      }
      return;
    }
  });

  // hook outbound socket so we can send get-candles
  await page.evaluate(() => { if (!window.__vfHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__vfsock = this; } catch (e) {} return O.call(this, d); }; window.__vfHooked = true; } });
  for (let i = 0; i < 30; i++) { if (await page.evaluate(() => !!(window.__vfsock && window.__vfsock.readyState === 1))) break; await sleep(1000); }
  let rn = 0;
  async function fetchHist(tag) {
    for (const id in ASSETS) { const rid = 'vf' + tag + id + '-' + (++rn); reqMap[rid] = Number(id);
      await page.evaluate(o => { const s = window.__vfsock; if (s && s.readyState === 1) s.send(JSON.stringify(o)); }, { name: 'sendMessage', request_id: rid, msg: { name: 'get-candles', version: '2.0', body: { active_id: Number(id), size: 60, to: Math.floor(serverMs / 1000), count: 100, only_closed: true } } });
      await sleep(150); }
    await sleep(4000);
  }

  if (SETTLE) {
    console.log(`[fidelity] SETTLEMENT mode — observing live trades for ${WINDOW_MS / 60000} min (run a live session alongside)...`);
    const out = path.join(LOGS, 'fidelity-settlements.jsonl');
    let lastN = 0;
    const end = Date.now() + WINDOW_MS;
    while (Date.now() < end) {
      await sleep(15000);
      while (settlements.length > lastN) {
        const s = settlements[lastN++];
        // predicted by candle rule: need close[entryFrom] and close[entryFrom+60] from the live stream
        const ce = stream[s.asset] && stream[s.asset].get(s.entryFrom);
        const cx = stream[s.asset] && stream[s.asset].get(s.entryFrom + 60);
        let predicted = null, actual = s.eff >= s.buy * 1.5 ? 'WIN' : (s.eff <= s.buy * 0.5 ? 'LOSS' : 'TIE');
        if (ce && cx && s.dir) { const up = cx.c > ce.c; predicted = cx.c === ce.c ? 'TIE' : ((s.dir === 'CALL' || s.dir === 'HIGHER') === up ? 'WIN' : 'LOSS'); }
        const match = predicted == null ? 'unknown' : (predicted === actual ? 'MATCH' : 'MISMATCH');
        const rec = { asset: ASSETS[s.asset], dir: s.dir, entryFrom: s.entryFrom, entryC: ce && ce.c, settleC: cx && cx.c, actual, predicted, match, eff: s.eff, buy: s.buy };
        fs.appendFileSync(out, JSON.stringify(rec) + '\n');
        console.log(`[settle] ${rec.asset} ${rec.dir} actual=${actual} candleRule=${predicted} -> ${match}  (entry ${rec.entryC} settle ${rec.settleC})`);
        if (match === 'MISMATCH') console.log(`         ⚠️ trade settled AGAINST the candle move — stale-fill / settlement divergence`);
      }
    }
    const done = settlements.length, mm = settlements.filter((_, i) => i < done).length; // summarized below from file
    const lines = fs.existsSync(out) ? fs.readFileSync(out, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse) : [];
    const known = lines.filter(l => l.match !== 'unknown'); const mism = known.filter(l => l.match === 'MISMATCH');
    console.log(`\n=== SETTLEMENT FIDELITY: ${lines.length} trades observed, ${known.length} checkable, ${mism.length} MISMATCH (${known.length ? (mism.length / known.length * 100).toFixed(1) : 0}%) ===`);
    console.log(mism.length ? 'Mismatches = real trades that settled opposite the candle rule the backtest assumes (execution divergence).' : 'All checkable trades settled consistent with the candle rule — backtest settlement model matches live payouts.');
    process.exit(0);
  }

  // LAYER 1: candle fidelity
  console.log(`[fidelity] CANDLE mode — capturing live stream for ${WINDOW_MS / 60000} min, then diffing vs get-candles history...`);
  await sleep(WINDOW_MS);
  console.log('[fidelity] fetching history (pass A)...'); await fetchHist('a');
  const histA = JSON.parse(JSON.stringify(Object.fromEntries(Object.entries(hist).map(([k, m]) => [k, Object.fromEntries(m)]))));
  console.log('[fidelity] waiting 30s, re-fetching history (pass B, revision check)...'); await sleep(30000);
  for (const id in ASSETS) hist[id] = new Map(); await fetchHist('b');

  let cmp = 0, exact = 0, flips = 0, maxDelta = 0, revised = 0; const flipList = [];
  for (const id in ASSETS) {
    const S = stream[id], H = hist[id], HA = histA[id] || {};
    const froms = [...S.keys()].filter(f => H.has(f)).sort((a, b) => a - b);
    for (const f of froms) {
      cmp++; const sc = S.get(f).c, hc = H.get(f).c; const d = Math.abs(sc - hc);
      if (d === 0) exact++; if (d > maxDelta) maxDelta = d;
      // outcome flip vs prior candle
      if (S.has(f - 60) && H.has(f - 60)) { if (sgn(sc - S.get(f - 60).c) !== sgn(hc - H.get(f - 60).c)) { flips++; flipList.push(`${ASSETS[id]}@${f}: stream ${sc} vs hist ${hc}`); } }
      // history revision: pass A close vs pass B close for the same candle
      if (HA[f] != null && HA[f].c !== hc) revised++;
    }
  }
  console.log(`\n=== CANDLE FIDELITY: live stream vs backtest history ===`);
  console.log(`  candles compared (in both sources): ${cmp}`);
  console.log(`  exact close match:                  ${exact}/${cmp} (${cmp ? (exact / cmp * 100).toFixed(2) : 0}%)`);
  console.log(`  max |close delta|:                  ${maxDelta}`);
  console.log(`  OUTCOME FLIPS (binary win<->loss):  ${flips}${flips ? '  ⚠️\n   ' + flipList.slice(0, 10).join('\n   ') : '  ✅'}`);
  console.log(`  history revised between re-fetches: ${revised} candle(s)`);
  console.log(`\nVerdict: ${flips === 0 ? 'live data the bot trades on == the data backtests use, to binary-outcome precision.' : 'live and backtest data DIVERGE on ' + flips + ' settleable candle(s) — backtest outcomes are not fully reliable.'}`);
  process.exit(0);
})().catch(e => { console.error('[fidelity] ERROR:', e.message); process.exit(1); });
