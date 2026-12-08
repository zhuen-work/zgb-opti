const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  await page.addInitScript(() => {
    const O = window.WebSocket; window.__iqsocks = [];
    function W(...a){ const ws=new O(...a); try{ if(/iqoption|quadcode|echo\/websocket/i.test(String(a[0]||''))) window.__iqsocks.push(ws); }catch(e){} return ws; }
    W.prototype=O.prototype; W.OPEN=O.OPEN; window.WebSocket=W;
  });
  let lastPrice = null, orderId = null, posId = null;
  page.on('websocket', ws => ws.on('framereceived', f => {
    if (typeof f.payload !== 'string') return;
    let p; try { p = JSON.parse(f.payload); } catch { return; }
    if (p.name === 'digital-option-client-price-generated' && p.msg && p.msg.asset_id === 1971) lastPrice = p.msg;
    if (p.name === 'digital-option-placed') { orderId = p.msg && p.msg.id; console.log('PLACED id=' + orderId); }
    if (p.name === 'position-changed' && p.msg && p.msg.raw_event) {
      const r = p.msg.raw_event.digital_options_position_changed1 || {};
      if (orderId && Array.isArray(r.order_ids) && r.order_ids.includes(orderId)) { if (!posId) console.log('POSID=' + r.id); posId = r.id; }
      if (r.id && r.id === posId) {
        if (r.status === 'closed') console.log('CLOSED raw_event: ' + JSON.stringify(r));
        else console.log('POS-CHG status=' + r.status);
      }
    }
  }));
  console.log('reloading + hooking...');
  await page.reload({ waitUntil: 'domcontentloaded', timeout: 60000 }).catch(e => console.log('reload warn ' + e.message));
  await sleep(11000);
  if (!lastPrice) { console.log('NO PRICE'); process.exit(1); }
  const sym = lastPrice.prices[0].call.symbol;
  const iid = sym.slice(0, sym.indexOf('T1M') + 3) + 'CSPT';
  const order = { name:'sendMessage', request_id:'ai_w', msg:{ name:'digital-options.place-digital-option', version:'3.0',
    body:{ user_balance_id:582558650, instrument_id:iid, amount:'2.56', instrument_index:lastPrice.instrument_index, asset_id:1971 } } };
  console.log('SENDING $2.56 HIGHER: ' + iid + ' idx=' + lastPrice.instrument_index);
  console.log(await page.evaluate(o => { const s=(window.__iqsocks||[]).filter(x=>x.readyState===1); if(!s.length) return 'NO-SOCK'; s[s.length-1].send(JSON.stringify(o)); return 'SENT'; }, order));
  await sleep(105000);   // watch through expiry
  console.log('done watching');
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
