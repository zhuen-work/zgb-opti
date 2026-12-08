// PASSIVE feed-health check: listen (no subscribes/sends) for ~15s and tally candle-generated + price frames
// per roster asset. Confirms the live bot's 18 feeds are all fresh. READ-ONLY — touches nothing.
const { chromium } = require('playwright-core');
const ROSTER = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ROSTER).map(Number);
const WIN = Number(process.env.WIN||15);
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:30000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand=new Map(), price=new Map(), lastCandleFrom=new Map(); let serverMs=0;
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    const m=p.msg;
    if(p.name==='timeSync'&&typeof m==='number') serverMs=m;
    if(p.name==='heartbeat'&&typeof m==='number') serverMs=m;
    if(p.name==='candle-generated'&&m&&m.size===60&&m.active_id!=null){ cand.set(m.active_id,(cand.get(m.active_id)||0)+1); lastCandleFrom.set(m.active_id,m.from); }
    if(p.name==='digital-option-client-price-generated'&&m&&m.asset_id!=null) price.set(m.asset_id,(price.get(m.asset_id)||0)+1);
  });
  console.log(`listening ${WIN}s (passive)...`);
  await new Promise(r=>setTimeout(r,WIN*1000));
  console.log(`\n=== FEED HEALTH · 18-asset roster · ${WIN}s window ===`);
  let okC=0, okP=0;
  for(const id of IDS){ const c=cand.get(id)||0, pr=price.get(id)||0;
    if(c>0)okC++; if(pr>0)okP++;
    const flag = (c>0&&pr>0)?'✅':(c>0?'⚠️ candle only (no price → cannot place)':(pr>0?'⚠️ price only (no candle → no signal)':'❌ DEAD'));
    console.log(`  ${ROSTER[id].padEnd(9)} candle/s:${(c/WIN).toFixed(1).padStart(4)}  price/s:${(pr/WIN).toFixed(1).padStart(4)}  ${flag}`); }
  console.log(`\n${okC}/18 streaming candles · ${okP}/18 streaming price · ${[...IDS].filter(id=>(cand.get(id)||0)>0&&(price.get(id)||0)>0).length}/18 fully healthy`);
  // candle recency: all live candles should share the same current minute bucket
  const froms=[...lastCandleFrom.values()]; const maxF=Math.max(...froms);
  const laggy=IDS.filter(id=>lastCandleFrom.has(id)&&lastCandleFrom.get(id)<maxF-60).map(id=>ROSTER[id]);
  console.log(laggy.length?`⚠️ lagging candle bucket: ${laggy.join(', ')}`:`candle buckets aligned (all on the current minute) ✓`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
