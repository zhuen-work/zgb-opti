// Probe: can we fetch candle history by SENDING a get-candles request (no reload)?
const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  let serverSec = Math.floor(Date.now()/1000);
  const got = [];
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl!=='string') return;
    let p; try{p=JSON.parse(pl);}catch{return;}
    if (p.name==='timeSync') serverSec = Math.floor(p.msg/1000);
    if (p.name==='candles' || (p.msg && p.msg.candles)) got.push(pl.slice(0,260));
  });
  // no-reload send hook
  await page.evaluate(() => { if(!window.__iqHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__iqsock=this; }catch(e){} return O.call(this,d); }; window.__iqHooked=true; } });
  await sleep(11000);
  const hooked = await page.evaluate(() => !!(window.__iqsock && window.__iqsock.readyState===1));
  console.log('socket hooked & open:', hooked, '| serverSec~', serverSec);
  const variants = [
    { name:'sendMessage', request_id:'p1', msg:{ name:'get-candles', version:'2.0', body:{ active_id:1971, size:60, to:serverSec, count:600, only_closed:true } } },
    { name:'sendMessage', request_id:'p2', msg:{ name:'get-candles', version:'1.0', body:{ active_id:1971, size:60, count:600, to:serverSec } } },
    { name:'get-candles', request_id:'p3', version:'2.0', body:{ active_id:1971, size:60, to:serverSec, count:600 } },
  ];
  for (const v of variants) {
    const r = await page.evaluate(o=>{ const s=window.__iqsock; if(!s||s.readyState!==1) return 'NO-SOCK'; s.send(JSON.stringify(o)); return 'sent'; }, v);
    console.log('sent variant', v.request_id, '->', r);
    await sleep(2500);
  }
  await sleep(2000);
  console.log('\ncandles responses received:', got.length);
  got.slice(0,3).forEach(s=>console.log('  ', s));
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
