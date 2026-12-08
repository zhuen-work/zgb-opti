// Probe whether IQ serves sub-minute candles (needed to backtest LEAD timing). Read-only.
const { chromium } = require('playwright-core');
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:30000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)&&p.msg.candles.length){const sz=p.msg.candles[0].to-p.msg.candles[0].from; got[sz]=(got[sz]||0)+p.msg.candles.length;}});
  await page.evaluate(()=>{if(!window.__pf){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__pfsock=this;}catch(e){}return O.call(this,d);};window.__pf=true;}}).catch(()=>{});
  let sockOk=false;
  for(let i=0;i<40;i++){sockOk=await page.evaluate(()=>!!(window.__pfsock&&window.__pfsock.readyState===1)); if(sockOk)break; await new Promise(r=>setTimeout(r,1000));}
  console.log('socket live:', sockOk, '· page:', page.url());
  const send=o=>page.evaluate(x=>{const s=window.__pfsock;if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(const sz of [60,1,5,10,15,30]){ await send({name:'sendMessage',request_id:'f'+(++rid),msg:{name:'get-candles',version:'2.0',body:{active_id:1857,size:sz,to:Math.floor(Date.now()/1000),count:60,only_closed:true}}}); await new Promise(r=>setTimeout(r,700)); }
  await new Promise(r=>setTimeout(r,3000));
  console.log('candle sizes returned (size_sec: count):', JSON.stringify(got));
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1);});
