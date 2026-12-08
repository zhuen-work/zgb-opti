// Probe: fetch balances by SENDING a request (no reload). Find practice balance 582558650.
const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const page = b.contexts().flatMap(c=>c.pages()).find(p=>/traderoom/i.test(p.url())) || b.contexts().flatMap(c=>c.pages())[0];
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  const got = [];
  client.on('Network.webSocketFrameReceived', e => {
    const pl = e.response && e.response.payloadData; if (typeof pl!=='string') return;
    if (/582558650/.test(pl) && /amount|balance/i.test(pl)) got.push(pl.slice(0,260));
  });
  await page.evaluate(() => { if(!window.__iqHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__iqsock=this; }catch(e){} return O.call(this,d); }; window.__iqHooked=true; } });
  for (let i=0;i<15 && !(await page.evaluate(()=>!!(window.__iqsock&&window.__iqsock.readyState===1))); i++) await sleep(1000);
  console.log('hooked:', await page.evaluate(()=>!!(window.__iqsock&&window.__iqsock.readyState===1)));
  const variants = [
    { name:'sendMessage', request_id:'b1', msg:{ name:'get-balances', version:'1.0', body:{} } },
    { name:'sendMessage', request_id:'b2', msg:{ name:'get-balances', version:'2.0', body:{ types_ids:[1,4], tournaments_statuses_ids:[] } } },
    { name:'sendMessage', request_id:'b3', msg:{ name:'get-user-balances', version:'1.0', body:{} } },
  ];
  for (const v of variants) { await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, v); await sleep(2500); }
  await sleep(1500);
  console.log('balance frames w/ 582558650:', got.length);
  got.slice(0,3).forEach(s=>console.log('  ', s));
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
