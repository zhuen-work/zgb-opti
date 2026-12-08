// BACKFILL: today's LOSING entries — recovery under seq1 (same asset, FIXED original dir) vs seq2 (same asset, ALTERNATE).
// L6 = up to 5 recovery legs every-other-candle; recovered at first win, else WIPE. Compare per entry + wipe count.
// seq1 legs dir = D,D,D,D,D (move resumes). seq2 legs dir = oppD,D,oppD,D,oppD (reversal catch).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2188:'USD/DOP' };
const U=(...a)=>Date.UTC(2026,5,14,...a,0)/1000; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const E=[
 {t:'A1  AUS200 ↑',            id:2048, exp:U(2,29), dir:'HIGHER'},
 {t:'A4  USD/DOP ↑',           id:2188, exp:U(2,51), dir:'HIGHER'},
 {t:'B5  US30   ↓',            id:1973, exp:U(3,49), dir:'LOWER'},
 {t:'B7  SOL    ↑',            id:1978, exp:U(3,59), dir:'HIGHER'},
 {t:'B8  SOL    ↓ [AM wipe]',  id:1978, exp:U(4,9),  dir:'LOWER'},
 {t:'EV2 SOL    ↓ [PM wipe]',  id:1978, exp:U(14,38),dir:'LOWER'},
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
  for(let blk=0;blk<4;blk++){ const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of ids){ const rid='q'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,4500));
  const settle=(M,Te,dir)=>{const ce=M&&M.get(Te),cs=M&&M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const sim=(M,entryFrom,D,scheme)=>{ const legs=[]; for(let r=1;r<=5;r++){ const Te=entryFrom+120*r;  // leg r expiry = entryExp+120r → leg entry candle = entryFrom+120r (validated vs live evening wipe)
      const dir = scheme==='seq1' ? D : scheme==='seq3' ? (r===1?opp(D):D) : (r%2===1?opp(D):D);
      const rr=settle(M,Te,dir); if(rr==null)return {out:'INCOMPLETE',legs};
      if(rr==='tie'){legs.push(`L${r}:tie`);continue;} legs.push(`L${r}:${dir[0]} ${rr[0].toUpperCase()}`);
      if(rr==='win')return {out:`recov L${r}`,legs}; }
    return {out:'WIPE',legs}; };
  console.log(`\n=== today's losing entries · seq1 vs seq2 vs seq3(alt-once-then-same) · L6 ===\n`);
  let w1=0,w2=0,w3=0,tot=0;
  for(const e of E){ const M=got[e.id]; const ef=e.exp-120;
    const er=settle(M,ef,e.dir); if(er!=='loss'){ console.log(`${e.t}: entry not a loss (${er}) — skip`); continue; } tot++;
    const r1=sim(M,ef,e.dir,'seq1'), r2=sim(M,ef,e.dir,'seq2'), r3=sim(M,ef,e.dir,'seq3');
    if(r1.out==='WIPE')w1++; if(r2.out==='WIPE')w2++; if(r3.out==='WIPE')w3++;
    console.log(`${e.t}`);
    console.log(`   seq1: ${r1.out.padEnd(8)} [${r1.legs.join(' ')}]`);
    console.log(`   seq2: ${r2.out.padEnd(8)} [${r2.legs.join(' ')}]`);
    console.log(`   seq3: ${r3.out.padEnd(8)} [${r3.legs.join(' ')}]`);
    console.log('');
  }
  console.log(`=== WIPES · seq1: ${w1}/${tot} · seq2: ${w2}/${tot} · seq3: ${w3}/${tot} (variance on a tiny sample, not EV) ===`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
