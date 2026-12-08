// Pick the top-N OTC digital assets by LIVE payout and write them to logs/roster.json ({id:name}) for the autotrader to use.
// Reads live ATM payout for every OTC digital instrument (same flow as backtest/otc-payouts.js), drops thin-book artifacts
// (>PAYMAX, since real OTC payout caps ~94%), ranks by payout desc, takes the top N. Run by launch-stack when DYNAMIC_ROSTER=1.
const { chromium } = require('playwright-core');
const fs = require('fs');
const path = require('path');
const N = Number(process.env.ROSTER_N || 18);
const PAYMAX = Number(process.env.ROSTER_PAYMAX || 0.96);   // drop reads above this as artifacts (real OTC <=~0.95)
const PAYFLOOR = Number(process.env.ROSTER_PAYFLOOR || 0.80);
const OUT = process.env.ROSTER_FILE || path.join(__dirname, '..', 'logs', 'roster.json');
const clean = n => String(n).replace(/-OTC$/i,'').replace(/-op$/i,'').replace(/:N$/i,'');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const names=new Map(), inst=new Map(), px=new Map();
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    const m=p.msg;
    const scan=(arr)=>{ if(!Array.isArray(arr))return; for(const it of arr){ const id=it.active_id??it.activeId??it.id; const nm=it.name||it.ticker||it.description||it.underlying; if(id!=null&&nm) names.set(id,String(nm)); } };
    if(m){ scan(m.underlying); scan(m.instruments&&m.instruments.length&&m.instruments[0].name?m.instruments:null); }
    if(p.name==='instruments'&&m&&Array.isArray(m.instruments)&&m.instruments.length&&m.instruments[0].index!=null){
      const aid=m.instruments[0].asset_id; const sixty=m.instruments.filter(x=>x.period===60).sort((a,b)=>a.expiration-b.expiration);
      const pick=sixty[0]||m.instruments.slice().sort((a,b)=>a.expiration-b.expiration)[0];
      if(pick&&aid!=null) inst.set(aid,{index:pick.index, spot:Number(pick.quote)}); }
    if(p.name==='digital-option-client-price-generated'&&m&&m.asset_id!=null&&Array.isArray(m.prices)){
      const rec=inst.get(m.asset_id); const spot=rec?rec.spot:null; if(!spot)return;
      let bestD=Infinity, atm=null; for(const pr of m.prices){ const d=Math.abs(Number(pr.strike)-spot); if(d<bestD){bestD=d; atm=pr;} }
      if(!atm)return; const asks=[atm.call&&atm.call.ask, atm.put&&atm.put.ask].filter(v=>typeof v==='number'&&v>1&&v<99);
      if(!asks.length)return; const ask=Math.min(...asks); const pay=100/ask-1;
      if(pay>0&&pay<1.5){ const prev=px.get(m.asset_id); if(prev==null||pay<prev) px.set(m.asset_id,pay); } }
  });
  await page.evaluate(()=>{if(!window.__pr){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__prsock=this;}catch(e){}return O.call(this,d);};window.__pr=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__prsock&&window.__prsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__prsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=1;
  await send({name:'sendMessage',request_id:'n'+(rid++),msg:{name:'get-underlying-list',version:'3.0',body:{type:'digital-option'}}});
  await new Promise(r=>setTimeout(r,2500));
  let ids=[...names.keys()].filter(id=>{const n=(names.get(id)||'');return /OTC/i.test(n)&&!/-op$/i.test(n)&&!/:N$/i.test(n);});
  for(const id of ids){ await send({name:'sendMessage',request_id:'i'+(rid++),msg:{name:'digital-option-instruments.get-instruments',version:'1.0',body:{asset_id:id}}}); await new Promise(r=>setTimeout(r,55)); }
  await new Promise(r=>setTimeout(r,4000));
  for(const [id,rec] of inst){ await send({name:'subscribeMessage',request_id:'s'+(rid++),msg:{name:'trading-settings.digital-option-client-price-generated',version:'1.0',params:{routingFilters:{instrument_type:'digital-option',asset_id:Number(id),instrument_index:rec.index}}}}); await new Promise(r=>setTimeout(r,40)); }
  await new Promise(r=>setTimeout(r,12000));
  const rows=[...px.entries()].map(([id,pay])=>({id,name:clean(names.get(id)||('asset-'+id)),pay}))
    .filter(r=>r.pay>=PAYFLOOR && r.pay<=PAYMAX)
    .sort((a,b)=>b.pay-a.pay);
  const top=rows.slice(0,N);
  const roster={}; for(const r of top) roster[r.id]=r.name;
  const MIN_WRITE = Number(process.env.ROSTER_MIN || Math.min(N,8));   // min qualifiers to write (user 2026-07-01: set ROSTER_MIN=1 to enforce a strict ≥PAYFLOOR roster even when the book is thin — no sub-floor fallback)
  if(Object.keys(roster).length < MIN_WRITE){ console.error(`pick-roster: only ${Object.keys(roster).length} qualified (< ROSTER_MIN=${MIN_WRITE}) — NOT writing, autotrader will use its default roster`); process.exit(2); }
  fs.writeFileSync(OUT, JSON.stringify(roster,null,2));
  console.log(`pick-roster: wrote ${Object.keys(roster).length} assets to ${OUT} (payout ${PAYFLOOR}-${PAYMAX}, top ${N} by payout):`);
  for(const r of top) console.log(`  ${String(r.id).padStart(5)}  ${r.name.padEnd(16)} ${(r.pay*100).toFixed(1)}%`);
  process.exit(0);
})().catch(e=>{console.error('pick-roster ERROR:',e.message); process.exit(1);});
