// For each of the 5 wipe trades: (A) candle-vs-live check (stale-feed), and (B) treating it as the FIRST loss,
// compare SEQ1 (same direction every recovery) vs SEQ2 (alternate direction), every-other-candle, L5 ladder.
// NOTE: recovery replays use historical candles, which DON'T match live for the stale-feed trades — so they
// show what would happen on clean candles, not necessarily live. The candle-vs-live check is the reliable part.
const { chromium } = require('playwright-core');
const U=(M,D,h,m)=>Math.floor(Date.UTC(2026,M,D,h,m,0)/1000);
const TRADES=[
  {id:1971,nm:'US500',  dir:'HIGHER', E:U(5,10,9,59)},
  {id:2436,nm:'USD/PHP',dir:'LOWER',  E:U(5,10,10,2)},
  {id:2432,nm:'USD/MYR',dir:'HIGHER', E:U(5,10,10,5)},
  {id:2048,nm:'AUS200', dir:'HIGHER', E:U(5,10,10,7)},
  {id:2432,nm:'USD/MYR',dir:'HIGHER', E:U(5,10,10,36)},
];
const STAKES=[7.29,15.67,33.69,74.20];
const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const recDirs=(D,seq)=> seq===1 ? [D,D,D,D] : [opp(D),D,opp(D),D];
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const IDS=[...new Set(TRADES.map(t=>t.id))]; const cand={}; for(const id of IDS)cand[id]=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cand[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cand[id].set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let k=0;k<22;k++){ const toK=Math.floor(Date.now()/1000)-k*36000; for(const id of IDS){ const rid='b'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to:toK,count:600,only_closed:true}}});
    await new Promise(r=>setTimeout(r,150)); } }
  await new Promise(r=>setTimeout(r,5000));
  const hhmm=t=>new Date(t*1000).toISOString().slice(11,16);
  function replay(m,A,dirs){ let recovered=false,lost=0,lines=[];
    for(let r=0;r<4;r++){ const ei=A+2*(r+1)*60,oi=ei+60; const e=m.get(ei),n=m.get(oi);
      if(e==null||n==null){ lines.push(`      r${r+1} no data`); break; }
      const up=n>e, won=(dirs[r]==='HIGHER')===up;
      lines.push(`      r${r+1} @${hhmm(ei)} ${dirs[r].padEnd(6)} $${STAKES[r].toFixed(2).padStart(6)} | ${up?'UP':'DN'} | ${won?'WIN ✅':'LOSS'}`);
      if(won){recovered=true;break;} else lost++;
    } return {recovered,lost,lines};
  }
  console.log(`\n=== WIPE TRADES: candle-vs-live + SEQ1 (same) vs SEQ2 (alternate) recovery, each as first loss ===\n`);
  const tally={1:{rec:0,wipe:0},2:{rec:0,wipe:0}};
  for(let ti=0;ti<TRADES.length;ti++){ const t=TRADES[ti]; const m=cand[t.id]; const A=t.E-60;
    const e=m.get(A),n=m.get(A+60);
    console.log(`TRADE ${ti+1}: ${t.nm} ${t.dir} @${hhmm(t.E)}  (live: LOSS)`);
    if(e==null||n==null){ console.log(`  no data\n`); continue; }
    const up=n>e, wonC=(t.dir==='HIGHER')===up;
    console.log(`  candle ${hhmm(A)}→${hhmm(A+60)} ${up?'UP':'DOWN'} → live would ${wonC?'WIN ❗ (stale-feed: contradicts live loss)':'LOSE ✓ (matches)'}`);
    for(const seq of [1,2]){ const r=replay(m,A,recDirs(t.dir,seq));
      if(r.recovered)tally[seq].rec++; else if(r.lost>=4)tally[seq].wipe++;
      console.log(`    SEQ${seq} (${seq===1?'same '+t.dir:'alt'}):`);
      r.lines.forEach(l=>console.log(l));
      console.log(`      => ${r.recovered?'RECOVERED on r'+(r.lost+1):(r.lost>=4?'WIPED':'unresolved')}`);
    }
    console.log('');
  }
  console.log(`SUMMARY across the 5 trades (on candle data — unreliable for stale-feed rows):`);
  console.log(`  SEQ1 (same dir):     recovered ${tally[1].rec}/5 · wiped ${tally[1].wipe}/5`);
  console.log(`  SEQ2 (alternate):    recovered ${tally[2].rec}/5 · wiped ${tally[2].wipe}/5`);
  console.log(`\n(Reliable takeaway = the candle-vs-live row; the recovery replays can't be trusted where the live feed was stale.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
