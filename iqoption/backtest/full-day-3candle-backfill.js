// BACKFILL: apply "skip if 3 same-colour candles in a row" to today's actual ENTRIES (the breakout signals that start streaks).
// Filter only gates ENTRIES (recovery legs aren't signal-gated), so the decisive test is the two WIPE-starting SOL entries.
// For each entry: colour of the 3 candles ending at the signal candle (from=exp-120, exp-180, exp-240). 3 same → SKIP.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 1941:'ETH/USD', 2188:'USD/DOP' };
const U=(...a)=>Date.UTC(2026,5,14,...a,0)/1000;
const E=[
 {t:'A1 AUS200 ↑',            id:2048, exp:U(2,29), dir:'HIGHER'},
 {t:'A2 AUS200 ↑',            id:2048, exp:U(2,36), dir:'HIGHER'},
 {t:'A3 XAUUSD ↑',            id:1857, exp:U(2,42), dir:'HIGHER'},
 {t:'A4 USD/DOP ↑',           id:2188, exp:U(2,51), dir:'HIGHER'},
 {t:'B5 US30 ↓',              id:1973, exp:U(3,49), dir:'LOWER'},
 {t:'B6 ETH/USD ↓',           id:1941, exp:U(3,53), dir:'LOWER'},
 {t:'B7 SOL/USD ↑',           id:1978, exp:U(3,59), dir:'HIGHER'},
 {t:'B8 SOL/USD ↓ [AM WIPE]', id:1978, exp:U(4,9),  dir:'LOWER', fatal:1},
 {t:'EV1 US30 ↓',             id:1973, exp:U(14,36), dir:'LOWER'},
 {t:'EV2 SOL/USD ↓ [PM WIPE]',id:1978, exp:U(14,38), dir:'LOWER', fatal:1},
];
const colCh=k=>{if(!k)return '?'; const d=k.c-k.o; return d>0?'G':d<0?'R':'-';};
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(id==null)return;if(!got[id])got[id]=new Map();for(const c of p.msg.candles)if(c.to-c.from===60)got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(E.map(e=>e.id))]; let rn=0;
  for(let blk=0; blk<4; blk++){ const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of ids){ const rid='b'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,4500));
  console.log(`\n=== today's ENTRIES under "skip if 3 same-colour in a row" ===\n`);
  console.log(`  entry                          3 candles (i-2,i-1,i)   filter   entry result`);
  let skippedWipes=0, totWipes=0;
  for(const e of E){ const M=got[e.id]; const ef=e.exp-120;
    const c0=M&&M.get(ef), c1=M&&M.get(ef-60), c2=M&&M.get(ef-120), cs=M&&M.get(e.exp-60);
    const cols=`${colCh(c2)}-${colCh(c1)}-${colCh(c0)}`;
    const three = c0&&c1&&c2 && colCh(c0)!=='-' && colCh(c0)===colCh(c1) && colCh(c1)===colCh(c2);
    const filt = three ? 'SKIP' : 'keep';
    let resu='?'; if(c0&&cs){ resu = ((e.dir==='HIGHER')===(cs.c>c0.c)) ? 'WIN' : (cs.c===c0.c?'tie':'LOSS'); }
    console.log(`  ${e.t.padEnd(28)}   ${cols.padEnd(20)}   ${filt.padEnd(6)}   ${resu}${e.fatal?'   ← wipe-starter':''}`);
    if(e.fatal){ totWipes++; if(three) skippedWipes++; }
  }
  console.log(`\n=== verdict ===`);
  console.log(`wipe-starting entries the filter would SKIP: ${skippedWipes} of ${totWipes}`);
  console.log(`(if both skipped → filter averts today's wipes; if not → it doesn't help where it mattered)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
