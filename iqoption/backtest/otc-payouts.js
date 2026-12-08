// Read LIVE payout for every OTC digital-option instrument.
// Flow per asset: get-instruments(asset_id) -> pick the 60s (period=60) instrument's `index` + `quote` (spot)
//                 -> subscribe trading-settings.digital-option-client-price-generated{asset_id,instrument_index}
//                 -> ATM ask (strike closest to spot) -> payout = 100/ask - 1.
// Prints OTC assets sorted by payout desc. Filter >=88% downstream.
const { chromium } = require('playwright-core');
const ONLY = process.env.ONLY ? process.env.ONLY.split(',').map(Number) : null; // optional id subset for validation
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const names=new Map();           // id -> name
  const inst=new Map();            // id -> {index, spot}
  const px=new Map();              // id -> best ATM payout
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    const m=p.msg;
    // names from underlying list
    const scan=(arr)=>{ if(!Array.isArray(arr))return; for(const it of arr){ const id=it.active_id??it.activeId??it.id; const nm=it.name||it.ticker||it.description||it.underlying; if(id!=null&&nm) names.set(id,String(nm)); } };
    if(m){ scan(m.underlying); scan(m.instruments&&m.instruments.length&&m.instruments[0].name?m.instruments:null); }
    // get-instruments response: pick 60s instrument
    if(p.name==='instruments'&&m&&Array.isArray(m.instruments)&&m.instruments.length&&m.instruments[0].index!=null){
      const aid=m.instruments[0].asset_id;
      const sixty=m.instruments.filter(x=>x.period===60).sort((a,b)=>a.expiration-b.expiration);
      const pick=sixty[0]||m.instruments.sort((a,b)=>a.expiration-b.expiration)[0];
      if(pick&&aid!=null) inst.set(aid,{index:pick.index, spot:Number(pick.quote)});
    }
    // price frame -> ATM ask -> payout
    if(p.name==='digital-option-client-price-generated'&&m&&m.asset_id!=null&&Array.isArray(m.prices)){
      const rec=inst.get(m.asset_id); const spot=rec?rec.spot:null; if(!spot)return;
      // ATM = strike closest to spot; payout = 100/ATM_ask - 1 (the quoted +XX%)
      let bestD=Infinity, atm=null;
      for(const pr of m.prices){ const d=Math.abs(Number(pr.strike)-spot); if(d<bestD){bestD=d; atm=pr;} }
      if(!atm)return;
      const asks=[atm.call&&atm.call.ask, atm.put&&atm.put.ask].filter(v=>typeof v==='number'&&v>1&&v<99);
      if(!asks.length)return;
      const ask=Math.min(...asks); const pay=100/ask-1;
      if(pay>0&&pay<1.2){ const prev=px.get(m.asset_id); if(prev==null||pay<prev) px.set(m.asset_id,pay); } // keep the most conservative (highest ask) ATM reading
    }
  });
  await page.evaluate(()=>{if(!window.__op){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__opsock=this;}catch(e){}return O.call(this,d);};window.__op=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__opsock&&window.__opsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__opsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=1;
  // 1) names
  await send({name:'sendMessage',request_id:'n'+(rid++),msg:{name:'get-underlying-list',version:'3.0',body:{type:'digital-option'}}});
  await new Promise(r=>setTimeout(r,2500));
  let ids=[...names.keys()].filter(id=>{const n=(names.get(id)||'');return /OTC/i.test(n)&&!/-op$/i.test(n)&&!/:N$/i.test(n);});
  if(ONLY) ids=ONLY;
  console.log('OTC candidates: '+ids.length);
  // 2) get-instruments per asset (to get 60s index + spot)
  for(const id of ids){ await send({name:'sendMessage',request_id:'i'+(rid++),msg:{name:'digital-option-instruments.get-instruments',version:'1.0',body:{asset_id:id}}}); await new Promise(r=>setTimeout(r,60)); }
  await new Promise(r=>setTimeout(r,4000));
  console.log('instruments resolved: '+inst.size);
  // 3) subscribe price for each resolved instrument
  for(const [id,rec] of inst){ if(ONLY&&!ONLY.includes(id))continue; await send({name:'subscribeMessage',request_id:'s'+(rid++),msg:{name:'trading-settings.digital-option-client-price-generated',version:'1.0',params:{routingFilters:{instrument_type:'digital-option',asset_id:Number(id),instrument_index:rec.index}}}}); await new Promise(r=>setTimeout(r,40)); }
  await new Promise(r=>setTimeout(r,12000));
  // report
  const rows=[...px.entries()].map(([id,pay])=>({id,name:names.get(id)||('asset-'+id),pay})).sort((a,b)=>b.pay-a.pay);
  console.log('\n=== OTC digital payouts (live ATM) ===');
  for(const r of rows) console.log('  '+String(r.id).padStart(5)+'  '+r.name.padEnd(16)+'  '+(r.pay*100).toFixed(1)+'%'+(r.pay>=0.88?'  ✓>=88':''));
  const qual=rows.filter(r=>r.pay>=0.88);
  console.log('\n>=88%: '+qual.length+' assets');
  console.log('IDS88='+qual.map(r=>r.id).join(','));
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1);});
