// BACKFILL the 2026-06-10 wipe with Seq2 recovery. Real wipe: 5 losses across different assets (signal-driven),
// first loss = US500 HIGHER @ ~09:59 UTC. Seq2 would instead recover on US500 with ALTERNATING direction every
// other candle. Replay Seq1 (same dir) and Seq2 (alternate) against US500's ACTUAL closes; same L5 stake ladder.
const { chromium } = require('playwright-core');
const US500=1971, PAYOUT=0.89;
const ANCHOR = Math.floor(Date.UTC(2026,5,10,9,58,0)/1000);   // entry candle of the first loss (closes 09:59 = the D0959 expiry)
const STAKES=[3.39,7.29,15.67,33.69,74.20];                   // actual L5 ladder from bal $134.24
const START=134.24;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const m=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){if(reqMap[p.request_id]!==US500)return;for(const c of p.msg.candles)if(c.to-c.from===60)m.set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let k=0;k<20;k++){ const toK=Math.floor(Date.now()/1000)-k*36000; const rid='bf'+(++rn); reqMap[rid]=US500;
    await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:US500,size:60,to:toK,count:600,only_closed:true}}});
    await new Promise(r=>setTimeout(r,150)); }
  await new Promise(r=>setTimeout(r,5000));
  const c=t=>m.get(t);
  // find anchor (or nearest available)
  let A=ANCHOR; if(!m.has(A)){ const ks=[...m.keys()].sort((a,b)=>Math.abs(a-ANCHOR)-Math.abs(b-ANCHOR)); A=ks[0]; }
  console.log(`\n=== BACKFILL 2026-06-10 WIPE with Seq2 recovery (US500 actual closes) ===`);
  console.log(`anchor entry candle: ${new Date(A*1000).toISOString()} (close ${c(A)})  [requested 09:58 UTC]\n`);
  console.log('US500 closes around the wipe window:');
  for(let t=A;t<=A+600;t+=60){ if(c(t)!=null) console.log(`  ${new Date(t*1000).toISOString().slice(11,16)}  ${c(t)}`); }
  function replay(name, dirs){
    let bal=START, wiped=false, recovered=false, log=[];
    for(let k=0;k<5;k++){ const ei=A+2*k*60, oi=ei+60; const e=c(ei), n=c(oi);
      if(e==null||n==null){ log.push(`  trade ${k+1}: NO DATA at ${new Date(ei*1000).toISOString().slice(11,16)}`); break; }
      const up=n>e, won=(dirs[k]==='HIGHER')===up;
      log.push(`  trade ${k+1} @${new Date(ei*1000).toISOString().slice(11,16)} ${dirs[k].padEnd(6)} $${STAKES[k].toFixed(2).padStart(6)} | ${e}→${n} ${up?'UP':'DN'} | ${won?'WIN ✅':'LOSS'}`);
      if(won){ bal+=STAKES[k]*PAYOUT; recovered=true; break; } else { bal-=STAKES[k]; if(k===4) wiped=true; }
    }
    console.log(`\n--- ${name} ---`); log.forEach(l=>console.log(l));
    console.log(`  => ${recovered?'RECOVERED, bal $'+bal.toFixed(2):(wiped?'WIPED to $'+Math.max(0,bal).toFixed(2):'unresolved $'+bal.toFixed(2))}`);
  }
  replay('SEQ1 (same dir: H,H,H,H,H)',   ['HIGHER','HIGHER','HIGHER','HIGHER','HIGHER']);
  replay('SEQ2 (alternate: H,L,H,L,H)',  ['HIGHER','LOWER','HIGHER','LOWER','HIGHER']);
  console.log(`\nACTUAL (signal-driven, different assets): all 5 lost -> WIPED to $0.00`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
