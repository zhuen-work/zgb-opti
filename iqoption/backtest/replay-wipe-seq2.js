// BACKFILL: replay today's wiping session's LOSING ENTRIES under L5 seq2 (same-asset recovery) instead of seq0.
// seq0 chained recovery across fresh signals; the fatal streak went SOL→XAU→DOP→ETH→AUS200 (5 losses, wipe).
// seq2 would instead recover on the SAME asset, alternating dir, every-other-candle. Did seq2 survive each streak?
// Entry candle: option iid expiry = settle-close time; entry candle from = expiry-120 (entry close = expiry-60).
const { chromium } = require('playwright-core');
const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
// today's actual base-stake entries that LOST (from log iids), L5 base each:
const ENTRIES = [
  {tag:'#1 US30  LOWER', id:1973, expSec:Date.UTC(2026,5,14,3,49,0)/1000, dir:'LOWER'},
  {tag:'#4 SOL   HIGHER',id:1978, expSec:Date.UTC(2026,5,14,3,59,0)/1000, dir:'HIGHER'},
  {tag:'#6 SOL   LOWER (fatal)', id:1978, expSec:Date.UTC(2026,5,14,4,9,0)/1000, dir:'LOWER'},
];
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(id==null)return;if(!got[id])got[id]=new Map();for(const c of p.msg.candles)if(c.to-c.from===60)got[id].set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(ENTRIES.map(e=>e.id))]; let rn=0;
  for(const id of ids){ const rid='r'+(++rn); reqMap[rid]=id;
    await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to:Math.floor(Date.now()/1000),count:600,only_closed:true}}});
    await new Promise(r=>setTimeout(r,300)); }
  await new Promise(r=>setTimeout(r,4000));
  console.log(`\n=== BACKFILL today's wipe under L5 seq2 (same-asset recovery) ===\n`);
  let anyWipe=false;
  for(const e of ENTRIES){ const M=got[e.id]; const entryFrom=e.expSec-120; const settleFrom=e.expSec-60;
    const ce=M&&M.get(entryFrom), cs=M&&M.get(settleFrom);
    if(ce==null||cs==null){ console.log(`${e.tag}: candles missing (entryFrom ${entryFrom}) — skip`); continue; }
    const entryWin=(e.dir==='HIGHER')===(cs>ce);
    let line=`${e.tag}: entry ${ce}→${cs} = ${entryWin?'WIN (mismatch!)':'LOSS ✓'}`;
    // seq2 recovery, same asset, L5 = 4 legs, every-other-candle, alternate (oppD,D,oppD,D)
    let outcome='WIPE', legseq=[];
    for(let r=0;r<4;r++){ const Te=settleFrom+120*(r+1); const rce=M.get(Te), rcs=M.get(Te+60);
      const rd=(r%2===0)?opp(e.dir):e.dir;
      if(rce==null||rcs==null){ outcome=`INCOMPLETE (leg ${r+1} candles missing)`; break; }
      if(rcs===rce){ legseq.push(`L${r+1}:${rd} tie`); continue; }
      const win=(rd==='HIGHER')===(rcs>rce); legseq.push(`L${r+1}:${rd} ${rce}→${rcs} ${win?'WIN':'loss'}`);
      if(win){ outcome=`RECOVERED at leg ${r+1}`; break; } }
    console.log(`  ${line}`);
    console.log(`    seq2 recovery: ${legseq.join('  |  ')}`);
    console.log(`    → ${outcome}\n`);
    if(outcome==='WIPE')anyWipe=true;
  }
  console.log(`=== seq0 (actual): WIPED on #6 (SOL→XAU→DOP→ETH→AUS200, 5 losses) ===`);
  console.log(`=== seq2 (backfill): ${anyWipe?'ALSO WIPED':'SURVIVED all three streaks — no wipe'} ===`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
