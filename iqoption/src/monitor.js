const { chromium } = require('playwright-core');
const fs = require('fs');

const ACTIVE_ID = parseInt(process.env.ACTIVE_ID || '1971', 10);
const SIZE = 60;          // 1-minute candles
const LEAD = 3;           // evaluate this many seconds before candle close
const VERBOSE = process.env.VERBOSE === '1';
const LOG = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\monitor.log';

function out(line) { console.log(line); }                        // stdout (notifications)
function vlog(line) { if (VERBOSE) console.log(line); else fs.appendFileSync(LOG, line + '\n'); }
const sma = (arr, n) => arr.length < n ? null : arr.slice(-n).reduce((a, b) => a + b, 0) / n;

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];

  let serverMs = null;
  const closesByFrom = new Map();          // from -> close (closed candles)
  let cur = null;                          // forming candle
  let evaluatedFor = null;

  const closesArr = () => [...closesByFrom.entries()].sort((a, b) => a[0] - b[0]).map(e => e[1]);
  const addClosed = (from, close) => { if (!closesByFrom.has(from)) closesByFrom.set(from, close); };

  function handle(payload) {
    let p; try { p = JSON.parse(payload); } catch { return; }
    switch (p.name) {
      case 'timeSync': serverMs = p.msg; tick(); break;
      case 'candles':
        if (p.msg && Array.isArray(p.msg.candles)) {
          let n = 0;
          for (const c of p.msg.candles) if (c.to - c.from === SIZE) { addClosed(c.from, c.close); n++; }
          if (n) vlog(`[seed] +${n} candles, history=${closesByFrom.size}`);
        }
        break;
      case 'first-candles':
        if (p.msg && p.msg.candles_by_size && p.msg.candles_by_size[String(SIZE)]) {
          const c = p.msg.candles_by_size[String(SIZE)];
          addClosed(c.from, c.close);
        }
        break;
      case 'candle-generated':
        if (p.msg && p.msg.active_id === ACTIVE_ID && p.msg.size === SIZE) {
          const m = p.msg;
          if (cur && m.from !== cur.from) {
            addClosed(cur.from, cur.close);
            vlog(`[closed] ${new Date(cur.to * 1000).toISOString()} O=${cur.open} C=${cur.close} H=${cur.max} L=${cur.min} hist=${closesByFrom.size}`);
          }
          cur = { from: m.from, to: m.to, open: m.open, close: m.close, min: m.min, max: m.max };
        }
        break;
    }
  }

  function tick() {
    if (!cur || serverMs == null) return;
    const remaining = cur.to - serverMs / 1000;
    if (remaining > LEAD || remaining < 0) return;     // only inside last LEAD secs
    if (evaluatedFor === cur.to) return;               // once per candle
    evaluatedFor = cur.to;

    const hist = closesArr();
    if (hist.length < 60) { vlog(`[skip] history ${hist.length} < 60`); return; }
    const provis = [...hist, cur.close];               // include forming candle's provisional close
    const ma10 = sma(provis, 10), ma20 = sma(provis, 20), ma60 = sma(provis, 60);
    const { close, max: high, min: low } = cur;
    const t = new Date(cur.to * 1000).toISOString();

    let sig = null;
    if (ma10 < ma20 && ma20 < ma60 && close < ma10 && high >= ma10) sig = 'LOWER';
    if (ma10 > ma20 && ma20 > ma60 && close > ma10 && low <= ma10) sig = 'HIGHER';

    const base = `t=${t} O=${cur.open.toFixed(3)} C=${close.toFixed(3)} H=${high.toFixed(3)} L=${low.toFixed(3)} | MA10=${ma10.toFixed(3)} MA20=${ma20.toFixed(3)} MA60=${ma60.toFixed(3)}`;
    if (sig) out(`SIGNAL ${sig} | ${base}`);
    else vlog(`[no-sig] ${base}`);
  }

  page.on('websocket', ws => {
    ws.on('framereceived', f => { if (typeof f.payload === 'string') handle(f.payload); });
  });
  out(`[monitor] up; active=${ACTIVE_ID} size=${SIZE} lead=${LEAD}s type=SMA; reloading to capture socket...`);
  await page.reload({ waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => out('reload warn: ' + e.message));
  // liveness heartbeat every 10 min (also keeps the process alive)
  setInterval(() => {
    const st = serverMs ? new Date(serverMs).toISOString() : 'n/a';
    out(`[hb] alive serverTime=${st} hist=${closesByFrom.size} cur=${cur ? new Date(cur.to * 1000).toISOString() : 'none'}`);
  }, 1800000);
  // stays alive streaming frames until the process is killed
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
