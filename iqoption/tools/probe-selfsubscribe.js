// PROVE the self-subscribe bootstrap for the full 18-asset roster on ONE tab (no panels needed):
//   per asset: get-instruments -> 60s instrument_index -> subscribe candle-generated + subscribe price.
// Reports, per asset, whether LIVE candle frames AND price frames arrive. READ-ONLY (places nothing).
const { chromium } = require('playwright-core');
const ROSTER = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ROSTER).map(Number);
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:30000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const idx=new Map();        // asset_id -> 60s instrument_index
  const candN=new Map();      // asset_id -> live candle-generated frame count
  const priceN=new Map();     // asset_id -> price frame count
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    const m=p.msg;
    if(p.name==='instruments'&&m&&Array.isArray(m.instruments)&&m.instruments.length&&m.instruments[0].index!=null){
      const aid=m.instruments[0].asset_id;
      const sixty=m.instruments.filter(x=>x.period===60).sort((a,b)=>a.expiration-b.expiration);
      const pick=sixty[0]||m.instruments.slice().sort((a,b)=>a.expiration-b.expiration)[0];
      if(pick&&aid!=null&&!idx.has(aid)){ idx.set(aid,pick.index);
        // subscribe price as soon as we have the index
        const sub={name:'subscribeMessage',request_id:'pp'+aid,msg:{name:'trading-settings.digital-option-client-price-generated',version:'1.0',params:{routingFilters:{instrument_type:'digital-option',asset_id:Number(aid),instrument_index:pick.index}}}};
        page.evaluate(o=>{const s=window.__sssock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},sub).catch(()=>{});
      }
    }
    if(p.name==='candle-generated'&&m&&m.size===60&&m.active_id!=null) candN.set(m.active_id,(candN.get(m.active_id)||0)+1);
    if(p.name==='digital-option-client-price-generated'&&m&&m.asset_id!=null) priceN.set(m.asset_id,(priceN.get(m.asset_id)||0)+1);
  });
  await page.evaluate(()=>{if(!window.__ssHook){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__sssock=this;}catch(e){}return O.call(this,d);};window.__ssHook=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__sssock&&window.__sssock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__sssock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  console.log(`bootstrapping ${IDS.length} assets (get-instruments + subscribe candle + price)...`);
  for(const id of IDS){
    await send({name:'sendMessage',request_id:'gi'+(++rid),msg:{name:'digital-option-instruments.get-instruments',version:'1.0',body:{asset_id:id}}});
    await send({name:'subscribeMessage',request_id:'cg'+(++rid),msg:{name:'candle-generated',version:'1.0',params:{routingFilters:{active_id:id,size:60}}}});
    await new Promise(r=>setTimeout(r,80));
  }
  console.log('subscribed. waiting 60s for live streams...');
  await new Promise(r=>setTimeout(r,60000));
  console.log('\n=== SELF-SUBSCRIBE RESULT (per asset, no panels) ===');
  let okCount=0;
  for(const id of IDS){ const c=candN.get(id)||0, pr=priceN.get(id)||0, hasIdx=idx.has(id);
    const ok=c>0&&pr>0; if(ok)okCount++;
    console.log(`  ${String(id).padStart(5)} ${ROSTER[id].padEnd(9)} candle:${String(c).padStart(3)} price:${String(pr).padStart(3)} idx:${hasIdx?'y':'-'}  ${ok?'✅':(c>0?'⚠️ no price (cannot place)':'❌ no candle')}`); }
  console.log(`\n${okCount}/${IDS.length} fully tradeable (live candle + price) on one tab, zero panels.`);
  // cleanup candle subs
  let r2=0; for(const id of IDS){ await send({name:'unsubscribeMessage',request_id:'cu'+(++r2),msg:{name:'candle-generated',version:'1.0',params:{routingFilters:{active_id:id,size:60}}}}); await new Promise(r=>setTimeout(r,40)); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
