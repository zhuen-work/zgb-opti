// BACKFILL: apply BB_EXPAND (expanding-any) filter to today's (2026-06-14) entries. Filter SKIPS a breakout if band width
// is not rising vs 3 candles ago. Signal candle from = exp-120; band = BB(20,2) ending there; 3-ago = ending exp-300.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 1941:'ETH/USD', 2188:'USD/DOP' };
const U=(...a)=>Date.UTC(2026,5,14,...a,0)/1000; const K=2,N=20;
const E=[
 {t:'A1  AUS200 ↑',           id:2048, exp:U(2,29), dir:'HIGHER', act:'LOSS'},
 {t:'A2  AUS200 ↑',           id:2048, exp:U(2,36), dir:'HIGHER', act:'WIN'},
 {t:'A3  XAUUSD ↑',           id:1857, exp:U(2,42), dir:'HIGHER', act:'WIN'},
 {t:'A4  USD/DOP ↑',          id:2188, exp:U(2,51), dir:'HIGHER', act:'LOSS'},
 {t:'B5  US30   ↓',           id:1973, exp:U(3,49), dir:'LOWER',  act:'LOSS'},
 {t:'B6  ETH/USD ↓',          id:1941, exp:U(3,53), dir:'LOWER',  act:'WIN'},
 {t:'B7  SOL    ↑',           id:1978, exp:U(3,59), dir:'HIGHER', act:'LOSS'},
 {t:'B8  SOL    ↓ [AM wipe]', id:1978, exp:U(4,9),  dir:'LOWER',  act:'LOSS', fatal:1},
 {t:'EV1 US30   ↓',           id:1973, exp:U(14,36),dir:'LOWER',  act:'WIN'},
 {t:'EV2 SOL    ↓ [PM wipe]', id:1978, exp:U(14,38),dir:'LOWER',  act:'LOSS', fatal:1},
];
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(id==null)return;if(!got[id])got[id]=new Map();for(const c of p.msg.candles)if(c.to-c.from===60)got[id].set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(E.map(e=>e.id))]; let rn=0;
  for(let blk=0;blk<6;blk++){ const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of ids){ const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,4500));
  const bwAt=(M,t)=>{ const cl=[]; for(let k=0;k<N;k++){ const v=M&&M.get(t-k*60); if(v==null)return null; cl.push(v); } const mean=cl.reduce((a,b)=>a+b,0)/N; if(mean<=0)return null; let v=0; for(const x of cl)v+=(x-mean)**2; return (2*K*Math.sqrt(v/N))/mean; };
  console.log(`\n=== today's entries under BB_EXPAND (skip if band not expanding vs 3 candles ago) ===\n`);
  console.log(`  entry                       bw@signal   bw@3-ago    filter   result`);
  let skippedWipes=0,totWipes=0,skippedWins=0,skippedLoss=0;
  for(const e of E){ const M=got[e.id]; const ef=e.exp-120; const bwN=bwAt(M,ef), bw3=bwAt(M,ef-180);
    let filt='?'; if(bwN!=null&&bw3!=null) filt = bwN>bw3 ? 'keep' : 'SKIP';
    const fp=(x)=> x==null?'  --  ':(x*100).toFixed(4)+'%';
    console.log(`  ${e.t.padEnd(26)}  ${fp(bwN).padEnd(10)}  ${fp(bw3).padEnd(10)}  ${filt.padEnd(6)}   ${e.act}${e.fatal?'  ← wipe-starter':''}`);
    if(filt==='SKIP'){ if(e.act==='WIN')skippedWins++; else skippedLoss++; if(e.fatal)skippedWipes++; }
    if(e.fatal)totWipes++;
  }
  console.log(`\n=== effect ===`);
  console.log(`skipped: ${skippedLoss} losing entries + ${skippedWins} winning entries`);
  console.log(`wipe-starting entries skipped: ${skippedWipes} of ${totWipes}`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
