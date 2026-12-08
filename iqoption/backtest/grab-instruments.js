// Capture the live digital-option instrument list (active_id -> name -> enabled) from IQ Option's WS,
// plus any active_ids currently streaming candles (the open charts). Read-only.
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const streaming=new Set(); const named=new Map(); const frameNames=new Set();
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name) frameNames.add(p.name);
    const m=p.msg;
    if(p.name==='candles'&&m&&m.active_id!=null) streaming.add(m.active_id);
    // underlying / instrument lists come in various shapes — scan for arrays of {active_id|id, name|ticker}
    const scan=(arr)=>{ if(!Array.isArray(arr))return; for(const it of arr){ const id=it.active_id??it.activeId??it.id; const nm=it.name||it.ticker||it.description||it.underlying; if(id!=null&&nm){ const en=(it.is_enabled??it.enabled??it.isEnabled??(it.schedule?true:undefined)); named.set(id,{name:String(nm),enabled:en}); } } };
    if(m){ scan(m.underlying); scan(m.instruments); scan(m.actives); scan(m.items); if(Array.isArray(m)) scan(m); }
  });
  await page.evaluate(()=>{if(!window.__gi){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__gisock=this;}catch(e){}return O.call(this,d);};window.__gi=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__gisock&&window.__gisock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  // ask for the digital-option underlying list (a few protocol variants)
  const reqs=[
    {name:'get-underlying-list',version:'3.0',body:{type:'digital-option'}},
    {name:'get-instruments',version:'4.0',body:{type:'digital-option'}},
    {name:'digital-option-instruments.get-underlying-list',version:'1.0',body:{}},
  ];
  let rid=1;
  for(const r of reqs){ await page.evaluate(o=>{const s=window.__gisock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:'gi'+(rid++),msg:r}); await new Promise(x=>setTimeout(x,800)); }
  await new Promise(r=>setTimeout(r,7000));
  console.log('\n=== frame names seen ===\n  '+[...frameNames].join(', '));
  console.log('\n=== currently STREAMING active_ids (open charts) ===\n  '+[...streaming].sort((a,b)=>a-b).join(', '));
  console.log('\n=== named instruments captured ('+named.size+') ===');
  const rows=[...named.entries()].sort((a,b)=>a[0]-b[0]);
  for(const [id,v] of rows){ const live=streaming.has(id)?' ◀ streaming':''; console.log('  '+String(id).padStart(5)+'  '+String(v.name).padEnd(16)+' enabled='+v.enabled+live); }
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
