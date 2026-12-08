// Probe: does IQ's get-candles return sub-minute (1s, 5s) candles, and how far back?
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p;try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const tag=reqMap[p.request_id]; if(!tag)return; const cs=p.msg.candles; const sizes={}; cs.forEach(c=>{const d=c.to-c.from; sizes[d]=(sizes[d]||0)+1;}); got[tag]={n:cs.length, sizes, first:cs[0]&&cs[0].from, last:cs[cs.length-1]&&cs[cs.length-1].to};}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const now=Math.floor(Date.now()/1000);
  const tests=[['1s',1],['5s',5],['10s',10],['15s',15],['30s',30]];
  let rn=0;
  for(const [tag,sz] of tests){ const rid='probe-'+(++rn); reqMap[rid]=tag; await page.evaluate(o=>{const s=window.__btsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:1971,size:sz,to:now,count:600,only_closed:true}}}); await new Promise(r=>setTimeout(r,400)); }
  await new Promise(r=>setTimeout(r,4000));
  console.log('requested | returned | actual sizes(sec:count) | span(min)');
  for(const [tag] of tests){ const g=got[tag]; if(!g){console.log(`${tag.padEnd(9)} | (no response)`); continue;} const span=g.first&&g.last?((g.last-g.first)/60).toFixed(1):'?'; console.log(`${tag.padEnd(9)} | ${String(g.n).padStart(8)} | ${JSON.stringify(g.sizes).padEnd(22)} | ${span}`); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
