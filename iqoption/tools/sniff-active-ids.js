// READ-ONLY sniff: capture live candle frames from the running Chrome, map active_id -> latest close price.
// Used to identify new panel assets by price (USOUSD ~83.48, EUR/JPY ~184.57). Does NOT place/modify anything.
const { chromium } = require('playwright-core');
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:30000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const px={};  // active_id -> latest close
  const scan=(o)=>{ if(o&&typeof o==='object'){ const id=o.active_id??o.activeId; const c=o.close??o.ask??o.value??o.bid; if(id!=null && typeof c==='number') px[id]=c; for(const k in o){ if(typeof o[k]==='object') scan(o[k]); } } };
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candle-generated'||p.name==='quotes'||p.name==='candles'||p.name==='first-candles'){ scan(p.msg); } });
  console.error('sniffing 15s...');
  await new Promise(r=>setTimeout(r,15000));
  const rows=Object.entries(px).map(([id,c])=>({id:Number(id),c})).sort((a,b)=>a.c-b.c);
  console.log('active_id  ·  latest_price');
  for(const r of rows) console.log(`  ${String(r.id).padStart(5)}  ·  ${r.c}`);
  console.log(`\n(match: USOUSD≈83.5, EUR/JPY≈184.6, XAUUSD≈4283, ETH≈1828, FR40≈8514, US30≈50863, SOL≈76, USD/ARS≈1429, USD/DOP≈58.9)`);
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1);});
