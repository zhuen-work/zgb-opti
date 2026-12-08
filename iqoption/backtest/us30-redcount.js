// Print US30 candle colours around the 09:50-10:00 UTC streak-5 recovery win (2026-06-15) to count reds before the green win candle.
const { chromium } = require('playwright-core');
const ID = 1973; const FROM = Date.UTC(2026,5,15,9,46,0)/1000, TO = Date.UTC(2026,5,15,10,2,0)/1000;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const M=new Map();
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){for(const c of p.msg.candles)if(c.to-c.from===60)M.set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:'us',msg:{name:'get-candles',version:'2.0',body:{active_id:ID,size:60,to:Math.floor(TO)+120,count:60,only_closed:true}}});
  await new Promise(r=>setTimeout(r,3500));
  const rows=[...M.entries()].filter(([f])=>f>=FROM&&f<=TO).sort((a,b)=>a[0]-b[0]);
  console.log('\nUS30 candles (UTC close-time · colour · open->close):');
  for(const [f,v] of rows){ const col=v.c>v.o?'GREEN':v.c<v.o?'RED ':'DOJI'; const t=new Date((f+60)*1000).toISOString().slice(11,19); console.log(`  ${t}  ${col}  ${v.o} -> ${v.c}`); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
