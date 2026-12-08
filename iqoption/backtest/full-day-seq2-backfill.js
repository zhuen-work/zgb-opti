// FULL-DAY BACKFILL: replay ALL of today's (2026-06-14) base-stake ENTRIES under L5 seq2 (same-asset recovery),
// continuous running balance, vs the actual seq0 path (Session A locked-in $139.22 via DANGER-RECOVERY, Session B wiped).
// Entries = the flat-state BB signals the bot actually took (asset+dir+expiry from log iids). seq2 swaps the recovery legs:
// same asset, alternate dir (oppD,D,oppD,D), every-other-candle, L5 ladder (entry + up to 4 recov; 4th = all-in), kill at 5 losses.
// Martingale sized like the bot: base=floor(bal/Lsum), legs base*M^r, final leg all-in. Payout p assumed 0.88 (flag: balance scales with p; WIPE/no-wipe does NOT).
const { chromium } = require('playwright-core');
const opp=d=>d==='HIGHER'?'LOWER':'HIGHER'; const fc=x=>Math.floor(x*100)/100;
const P=0.88, M=2.15, START=126.89; const Lsum=[0,1,2,3,4].reduce((s,k)=>s+M**k,0); // L5 ladder sum
const A={AUS200:2048,XAUUSD:1857,'USD/DOP':2188,US30:1973,'ETH/USD':1941,'SOL/USD':1978};
const U=(...a)=>Date.UTC(2026,5,14,...a)/1000;
// today's 8 base-stake entries, chronological (expiry sec, dir), with the ACTUAL live result for sanity-check:
const ENTRIES=[
  {tag:'A1 AUS200 ↑', id:A.AUS200, exp:U(2,29,0), dir:'HIGHER', act:'LOSS'},
  {tag:'A2 AUS200 ↑', id:A.AUS200, exp:U(2,36,0), dir:'HIGHER', act:'WIN'},
  {tag:'A3 XAUUSD ↑', id:A.XAUUSD, exp:U(2,42,0), dir:'HIGHER', act:'WIN'},
  {tag:'A4 USDDOP ↑', id:A['USD/DOP'], exp:U(2,51,0), dir:'HIGHER', act:'LOSS'},
  {tag:'B5 US30   ↓', id:A.US30,   exp:U(3,49,0), dir:'LOWER',  act:'LOSS'},
  {tag:'B6 ETHUSD ↓', id:A['ETH/USD'], exp:U(3,53,0), dir:'LOWER',  act:'WIN'},
  {tag:'B7 SOLUSD ↑', id:A['SOL/USD'], exp:U(3,59,0), dir:'HIGHER', act:'LOSS'},
  {tag:'B8 SOLUSD ↓ (fatal)', id:A['SOL/USD'], exp:U(4,9,0), dir:'LOWER', act:'LOSS'},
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
  for(const id of ids){ const rid='f'+(++rn); reqMap[rid]=id;
    await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to:Math.floor(Date.now()/1000),count:600,only_closed:true}}});
    await new Promise(r=>setTimeout(r,300)); }
  await new Promise(r=>setTimeout(r,4500));
  const res=(M,Te,dir)=>{const ce=M&&M.get(Te),cs=M&&M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  console.log(`\n=== FULL-DAY seq2 backfill · start $${START} · payout ${P} · L5 ladder ===\n`);
  let bal=START, wiped=false, mismatch=0;
  for(const e of ENTRIES){ if(wiped)break; const cm=got[e.id]; const entryFrom=e.exp-120, settleFrom=e.exp-60;
    const er=res(cm,entryFrom,e.dir);
    const sane=(er==='win'?'WIN':er==='loss'?'LOSS':er)===e.act?'✓':`✗ got ${er}`; if(sane[0]==='✗')mismatch++;
    const base=fc(bal/Lsum);
    if(er==='win'||er==='tie'){ if(er==='win')bal=fc(bal+base*P); console.log(`${e.tag.padEnd(22)} entry WIN   stake $${base.toFixed(2)}  → bal $${bal.toFixed(2)}   [live ${e.act} ${sane}]`); continue; }
    // entry LOSS → seq2 recovery
    bal=fc(bal-base); let legs=[`entry -$${base.toFixed(2)}`], done=false;
    for(let r=1;r<=4;r++){ const Te=settleFrom+120*r; const rd=(r%2===1)?opp(e.dir):e.dir; const allin=(r===4);
      let stake=allin?fc(bal):fc(base*M**r); if(stake>bal)stake=fc(bal);
      const rr=res(cm,Te,rd);
      if(rr==null){ legs.push(`L${r} candles-missing`); done=true; console.log(`${e.tag.padEnd(22)} INCOMPLETE  ${legs.join(' | ')}`); break; }
      if(rr==='tie'){ legs.push(`L${r}:${rd} tie`); continue; }
      if(rr==='win'){ bal=fc(bal+stake*P); legs.push(`L${r}:${rd} +$${(stake*P).toFixed(2)} WIN`); done=true; console.log(`${e.tag.padEnd(22)} RECOV L${r}   ${legs.join(' | ')}  → bal $${bal.toFixed(2)}   [live ${e.act} ${sane}]`); break; }
      bal=fc(bal-stake); legs.push(`L${r}:${rd} -$${stake.toFixed(2)} loss`);
      if(allin||bal<0.05){ wiped=true; done=true; console.log(`${e.tag.padEnd(22)} 💥 WIPE     ${legs.join(' | ')}  → bal $${bal.toFixed(2)}`); break; }
    }
    if(!done){ /*loop fell through without resolve*/ }
  }
  console.log(`\n=== RESULT ===`);
  console.log(`seq0 (actual): Session A locked $139.22 (DANGER-RECOVERY), Session B WIPED → end ~$0.01`);
  console.log(`seq2 (backfill, continuous): end $${bal.toFixed(2)}${wiped?'  (WIPED)':'  (survived)'}`);
  console.log(`sanity: ${mismatch} entry/result mismatches of ${ENTRIES.length}`);
  console.log(`note: caps not re-segmented (seq0's DANGER-RECOVERY banked Session A early); payout 0.88 assumed — balance scales with payout, wipe/no-wipe does not.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
