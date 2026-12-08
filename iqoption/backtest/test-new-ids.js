const { chromium } = require('playwright-core');
const TEST = {77:'EUR/GBP',79:'EUR/JPY',84:'GBP/JPY'};
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=0; got[id]+=p.msg.candles.length;}});
  await page.evaluate(()=>{if(!window.__t){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__tsock=this;}catch(e){}return O.call(this,d);};window.__t=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__tsock&&window.__tsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(const id of Object.keys(TEST)){const rid='t'+id+'-'+(++rn); reqMap[rid]=+id;
    await page.evaluate(o=>{const s=window.__tsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:+id,size:60,to:Math.floor(Date.now()/1000),count:30,only_closed:true}}});
    await new Promise(r=>setTimeout(r,400)); }
  await new Promise(r=>setTimeout(r,4000));
  console.log('\n=== new-asset candle availability ===');
  for(const [id,nm] of Object.entries(TEST)) console.log('  '+String(id).padStart(5)+'  '+nm.padEnd(10)+' candles='+(got[id]||0)+(got[id]?'  ✅':'  ❌ NO DATA'));
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
