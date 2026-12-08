// BACKFILL: today's (2026-06-14) losing entries vs the TOP-8 recovery patterns from the 32-pattern L6 backtest.
// pattern bits: D=original dir (0), O=opposite (1), legs 1-5. leg r settles at entryFrom+120*r. Recover at first win else WIPE.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2188:'USD/DOP' };
const U=(...a)=>Date.UTC(2026,5,14,...a,0)/1000; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const E=[
 {t:'A1  AUS200 ↑',           id:2048, exp:U(2,29), dir:'HIGHER'},
 {t:'A4  USD/DOP ↑',          id:2188, exp:U(2,51), dir:'HIGHER'},
 {t:'B5  US30   ↓',           id:1973, exp:U(3,49), dir:'LOWER'},
 {t:'B7  SOL    ↑',           id:1978, exp:U(3,59), dir:'HIGHER'},
 {t:'B8  SOL    ↓ [AM wipe]', id:1978, exp:U(4,9),  dir:'LOWER'},
 {t:'EV2 SOL    ↓ [PM wipe]', id:1978, exp:U(14,38),dir:'LOWER'},
];
const PATS=[
 {s:'DDDOO',b:[0,0,0,1,1],n:'#1'}, {s:'ODDDO',b:[1,0,0,0,1],n:'#2'}, {s:'DOODO',b:[0,1,1,0,1],n:'#3'},
 {s:'DDOOD',b:[0,0,1,1,0],n:'#4'}, {s:'DDODD',b:[0,0,1,0,0],n:'#5'}, {s:'ODDDD',b:[1,0,0,0,0],n:'#6 seq3'},
 {s:'DDODO',b:[0,0,1,0,1],n:'#7'}, {s:'DODOD',b:[0,1,0,1,0],n:'#8'},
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
    for(const id of ids){ const rid='t'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,4500));
  const settle=(M,Te,dir)=>{const ce=M&&M.get(Te),cs=M&&M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const sim=(M,ef,D,bits)=>{ for(let r=1;r<=5;r++){ const rr=settle(M,ef+120*r, bits[r-1]?opp(D):D); if(rr==null)return '·'; if(rr==='tie')continue; if(rr==='win')return 'L'+r; } return 'WIPE'; };
  // verify entries are losses
  const valid=E.filter(e=>settle(got[e.id], e.exp-120, e.dir)==='loss');
  console.log(`\n=== today's 6 losing entries vs TOP-8 patterns · recovery leg (lower=faster) / WIPE ===\n`);
  const hdr='  pattern  name      '+valid.map(e=>e.t.split(' ')[0].padStart(5)).join(' ');
  console.log(hdr+'   WIPES');
  for(const P of PATS){ let wipes=0; const cells=valid.map(e=>{ const r=sim(got[e.id], e.exp-120, e.dir, P.b); if(r==='WIPE')wipes++; return r.padStart(5); });
    console.log(`  ${P.s}    ${P.n.padEnd(8)}  ${cells.join(' ')}   ${wipes}/6${wipes?'  💥':''}`);
  }
  console.log(`\n(EV2 = the streak that actually wiped live under seq2. Columns: ${valid.map(e=>e.t.split(' ')[0]).join(', ')})`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
