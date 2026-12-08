// Probe digital-option instrument list structure to find (asset_id -> instrument_index) for the nearest 1-min expiry.
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const frames=[];
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(/instrument/i.test(p.name||'') && p.msg){ frames.push({name:p.name, slice:JSON.stringify(p.msg).slice(0,500)}); }
  });
  await page.evaluate(()=>{if(!window.__pi){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__pisock=this;}catch(e){}return O.call(this,d);};window.__pi=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__pisock&&window.__pisock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const reqs=[
    {name:'digital-option-instruments.get-instruments',version:'1.0',body:{asset_id:2045}},
  ];
  let rid=1;
  for(const r of reqs){ await page.evaluate(o=>{const s=window.__pisock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:'pi'+(rid++),msg:r}); await new Promise(x=>setTimeout(x,1500)); }
  await new Promise(r=>setTimeout(r,5000));
  console.log('frames seen: '+frames.length);
  for(const f of frames.slice(0,8)) console.log('\n['+f.name+']\n  '+f.slice);
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1);});
