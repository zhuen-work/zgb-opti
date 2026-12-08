// FULL BACKFILL under CURRENT config: L6 · seq3 (oppD,D,D,D,D) · BB_EXPAND filter · corrected leg timing (entryFrom+120*r).
// Two balance threads: morning ($126.89, the seq0-wipe day) and evening ($163.90, the seq2-wipe session). payout 0.88.
// BB_EXPAND: skip a breakout entry if band width not rising vs 3 candles ago (computed live from candles).
const { chromium } = require('playwright-core');
const opp=d=>d==='HIGHER'?'LOWER':'HIGHER'; const fc=x=>Math.floor(x*100)/100;
const P=0.88, M=2.1525, K=2, N=20; const Lsum=[0,1,2,3,4,5].reduce((s,k)=>s+M**k,0); // L6 ladder
const A={AUS200:2048,XAUUSD:1857,'USD/DOP':2188,US30:1973,'ETH/USD':1941,'SOL/USD':1978};
const U=(...a)=>Date.UTC(2026,5,14,...a,0)/1000;
const MORNING=[
 {t:'A1 AUS200 ↑', id:A.AUS200, exp:U(2,29), dir:'HIGHER'}, {t:'A2 AUS200 ↑', id:A.AUS200, exp:U(2,36), dir:'HIGHER'},
 {t:'A3 XAUUSD ↑', id:A.XAUUSD, exp:U(2,42), dir:'HIGHER'}, {t:'A4 USDDOP ↑', id:A['USD/DOP'], exp:U(2,51), dir:'HIGHER'},
 {t:'B5 US30   ↓', id:A.US30,   exp:U(3,49), dir:'LOWER'},  {t:'B6 ETHUSD ↓', id:A['ETH/USD'], exp:U(3,53), dir:'LOWER'},
 {t:'B7 SOLUSD ↑', id:A['SOL/USD'], exp:U(3,59), dir:'HIGHER'}, {t:'B8 SOLUSD ↓', id:A['SOL/USD'], exp:U(4,9), dir:'LOWER'},
];
const EVENING=[ {t:'EV1 US30 ↓', id:A.US30, exp:U(14,36), dir:'LOWER'}, {t:'EV2 SOLUSD ↓', id:A['SOL/USD'], exp:U(14,38), dir:'LOWER'} ];
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(id==null)return;if(!got[id])got[id]=new Map();for(const c of p.msg.candles)if(c.to-c.from===60)got[id].set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set([...MORNING,...EVENING].map(e=>e.id))]; let rn=0;
  for(let blk=0;blk<6;blk++){ const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of ids){ const rid='z'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,180)); } }
  await new Promise(r=>setTimeout(r,4500));
  const res=(M,Te,dir)=>{const ce=M&&M.get(Te),cs=M&&M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const bwAt=(M,t)=>{ const cl=[]; for(let k=0;k<N;k++){ const v=M&&M.get(t-k*60); if(v==null)return null; cl.push(v); } const mean=cl.reduce((a,b)=>a+b,0)/N; if(mean<=0)return null; let v=0; for(const x of cl)v+=(x-mean)**2; return (2*K*Math.sqrt(v/N))/mean; };
  function runThread(name, ENTRIES, start){
    console.log(`\n--- ${name} · start $${start.toFixed(2)} ---`); let bal=start, wiped=false;
    for(const e of ENTRIES){ if(wiped)break; const cm=got[e.id]; const ef=e.exp-120, sf=e.exp-60;
      const bwN=bwAt(cm,ef), bw3=bwAt(cm,ef-180);
      if(bwN!=null&&bw3!=null&&!(bwN>bw3)){ console.log(`${e.t.padEnd(14)} SKIP (BB_EXPAND: band contracting)`); continue; }
      const er=res(cm,ef,e.dir); const base=fc(bal/Lsum);
      if(er==='win'||er==='tie'){ if(er==='win')bal=fc(bal+base*P); console.log(`${e.t.padEnd(14)} entry WIN  $${base.toFixed(2)} → bal $${bal.toFixed(2)}`); continue; }
      if(er==null){ console.log(`${e.t.padEnd(14)} candles missing — skip`); continue; }
      bal=fc(bal-base); let legs=[`entry -$${base.toFixed(2)}`], done=false;
      for(let r=1;r<=5;r++){ const Te=ef+120*r; const rd=(r===1)?opp(e.dir):e.dir; const allin=(r===5);
        let stake=allin?fc(bal):fc(base*M**r); if(stake>bal)stake=fc(bal);
        const rr=res(cm,Te,rd);
        if(rr==null){ legs.push(`L${r} missing`); done=true; break; }
        if(rr==='tie'){ legs.push(`L${r}:tie`); continue; }
        if(rr==='win'){ bal=fc(bal+stake*P); legs.push(`L${r}:${rd[0]} +$${(stake*P).toFixed(2)} W`); done=true; console.log(`${e.t.padEnd(14)} RECOV L${r} [${legs.join(' ')}] → bal $${bal.toFixed(2)}`); break; }
        bal=fc(bal-stake); legs.push(`L${r}:${rd[0]} -$${stake.toFixed(2)} l`);
        if(allin||bal<0.05){ wiped=true; done=true; console.log(`${e.t.padEnd(14)} 💥 WIPE [${legs.join(' ')}] → bal $${bal.toFixed(2)}`); break; }
      }
    }
    console.log(`${name} END · bal $${bal.toFixed(2)}${wiped?'  (WIPED)':''}`); return {bal,wiped};
  }
  console.log(`\n=== FULL backfill · L6 seq3 + BB_EXPAND · corrected timing · payout ${P} ===`);
  const m=runThread('MORNING', MORNING, 126.89);
  const ev=runThread('EVENING', EVENING, 163.90);
  console.log(`\n=== vs ACTUAL ===`);
  console.log(`actual seq0 morning: banked $139.22 (DANGER-RECOVERY) then Session B WIPED`);
  console.log(`actual seq2 evening: WIPED $163.90 → $0.01`);
  console.log(`seq3 backfill: morning ended $${m.bal.toFixed(2)}${m.wiped?' WIPED':''} · evening ended $${ev.bal.toFixed(2)}${ev.wiped?' WIPED':''}`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
