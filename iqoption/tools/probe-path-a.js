// PATH A PROBE: can we get LIVE candle-generated streams for actives that are NOT on an open UI panel,
// by sending an explicit subscribeMessage over the single tab's socket? If yes → 18+ assets on one tab, no 2nd tab.
// READ-ONLY for trading (only sends candle subscribe/unsubscribe frames; places NO orders).
const { chromium } = require('playwright-core');
// non-panel test actives (NOT in the current 9-roster 2045,2188,1941,76,1857,1973,2270,1971,2048):
const TEST = [2432, 2431, 2403];  // USD/MYR-OTC, USD/SAR-OTC, NVDA-OTC
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:30000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const seenBefore=new Map(), seenAfter=new Map();  // active_id -> count of candle-generated frames
  let phase='before';
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candle-generated' && p.msg && p.msg.size===60){ const id=p.msg.active_id; if(id==null)return; const m=(phase==='before'?seenBefore:seenAfter); m.set(id,(m.get(id)||0)+1); } });
  // install send hook to capture the socket
  await page.evaluate(()=>{if(!window.__paHook){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__pasock=this;}catch(e){}return O.call(this,d);};window.__paHook=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__pasock&&window.__pasock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  console.log('socket hooked. measuring BASELINE (open-panel streams) for 10s...');
  await new Promise(r=>setTimeout(r,10000));
  const baseIds=[...seenBefore.keys()].sort((a,b)=>a-b);
  console.log('baseline candle-generated active_ids (open panels):', baseIds.join(', ')||'(none)');
  console.log('TEST actives (non-panel):', TEST.join(', '), '— in baseline?', TEST.map(id=>`${id}:${seenBefore.has(id)?'YES':'no'}`).join(' '));
  // subscribe to candle-generated for the non-panel test actives (try the standard Quadcode format)
  phase='after';
  let rid=0;
  for(const id of TEST){
    const sub={name:'subscribeMessage',request_id:'pa'+(++rid),msg:{name:'candle-generated',version:'1.0',params:{routingFilters:{active_id:id,size:60}}}};
    const ok=await page.evaluate(o=>{const s=window.__pasock; if(s&&s.readyState===1){s.send(JSON.stringify(o));return 'SENT';}return 'NO-SOCK';},sub);
    console.log(`subscribe candle-generated active_id=${id}: ${ok}`);
    await new Promise(r=>setTimeout(r,300));
  }
  console.log('waiting 45s for streams...');
  await new Promise(r=>setTimeout(r,45000));
  console.log('\n=== RESULT (frames received AFTER subscribe) ===');
  for(const id of TEST){ const n=seenAfter.get(id)||0; console.log(`  active_id ${id}: ${n} candle-generated frame(s)  ->  ${n>0?'✅ STREAMS without panel (PATH A WORKS)':'❌ no stream (needs panel / Path B)'}`); }
  const otherAfter=[...seenAfter.keys()].filter(id=>!TEST.includes(id)).sort((a,b)=>a-b);
  console.log('\n(other active_ids still streaming after = the open panels):', otherAfter.join(', ')||'(none)');
  // cleanup: unsubscribe the test actives so we don't leave stray subs on the live socket
  for(const id of TEST){ const uns={name:'unsubscribeMessage',request_id:'pau'+(++rid),msg:{name:'candle-generated',version:'1.0',params:{routingFilters:{active_id:id,size:60}}}};
    await page.evaluate(o=>{const s=window.__pasock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},uns); await new Promise(r=>setTimeout(r,150)); }
  console.log('\n(cleaned up test subscriptions)');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
