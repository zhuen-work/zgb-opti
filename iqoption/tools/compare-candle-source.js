// ROOT-CAUSE: does the live candle-generated stream give a DIFFERENT high/low than get-candles for self-subscribed (non-panel)
// assets? Capture live candle-generated, record each candle's final O/C/max/min, then fetch get-candles for the same `from`
// and compare. If non-panel high/low (range) differs but a panel control matches → the self-subscribe candle stream is the bug.
const { chromium } = require('playwright-core');
const TEST = {2123:'USD/SEK(np)', 2113:'AUD/JPY(np)', 1971:'US500(panel)', 1857:'XAUUSD(panel)'};
const IDS = Object.keys(TEST).map(Number);
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:30000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const live={};   // id -> Map(from -> {o,c,max,min}) from candle-generated (last value before roll)
  const cur={};    // id -> current forming {from,o,c,max,min}
  const gc={};     // id -> Map(from -> {o,c,hi,lo}) from get-candles
  const reqMap={};
  IDS.forEach(id=>{live[id]=new Map();});
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candle-generated'&&p.msg&&p.msg.size===60){const m=p.msg,id=m.active_id; if(!live[id])return;
      const c=cur[id]; if(c&&m.from!==c.from){ live[id].set(c.from,{o:c.o,c:c.c,max:c.max,min:c.min}); }
      cur[id]={from:m.from,o:m.open,c:m.close,max:m.max,min:m.min}; }
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!gc[id])gc[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high,lo=c.min!=null?c.min:c.low; gc[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__cc){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__ccsock=this;}catch(e){}return O.call(this,d);};window.__cc=true;}}).catch(()=>{});
  for(let i=0;i<20;i++){const ok=await page.evaluate(()=>!!(window.__ccsock&&window.__ccsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,500));}
  console.log('capturing live candle-generated for ~150s (need a few candle rolls)...');
  await new Promise(r=>setTimeout(r,150000));
  // fetch get-candles for the same window
  let rid=0; for(const id of IDS){ reqMap['g'+id]=id; await page.evaluate(o=>{const s=window.__ccsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:'g'+id,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to:Math.floor(Date.now()/1000),count:20,only_closed:true}}}); await new Promise(r=>setTimeout(r,200)); }
  await new Promise(r=>setTimeout(r,4000));
  const BR=(o,c,hi,lo)=>{const rng=hi-lo; return rng>0?Math.abs(c-o)/rng:null;};
  for(const id of IDS){ console.log(`\n=== ${TEST[id]} (id ${id}) — live candle-generated vs get-candles ===`);
    const froms=[...live[id].keys()].filter(f=>gc[id]&&gc[id].has(f)).sort((a,b)=>a-b).slice(-4);
    if(!froms.length){console.log('  (no overlapping candles captured)'); continue;}
    for(const f of froms){ const L=live[id].get(f), G=gc[id].get(f);
      const lr=(L.max-L.min), gr=(G.hi-G.lo);
      const lbr=BR(L.o,L.c,L.max,L.min), gbr=BR(G.o,G.c,G.hi,G.lo);
      console.log(`  from ${f}: LIVE range=${lr.toFixed(5)} sigBR=${lbr!=null?lbr.toFixed(2):'-'}  |  GC range=${gr.toFixed(5)} sigBR=${gbr!=null?gbr.toFixed(2):'-'}  |  rangeΔ=${(lr-gr).toFixed(5)} ${Math.abs(lr-gr)>gr*0.15?'<-- DIFFERS':''}`);
    }
  }
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
