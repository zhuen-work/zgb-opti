// Backfill the just-wiped PAPER session with SEQ2 instead of SEQ1. Real session (all US500 HIGHER):
//   trade2 (first loss) entryFrom 1781148000 HIGHER $2.56 ; Seq1 recovery HIGHER @ +120/+240/+360/+480 all LOST.
// SEQ2 would alternate from the OPPOSITE: LOWER, HIGHER, LOWER, HIGHER. Replay both vs US500's real candles.
const { chromium } = require('playwright-core');
const US500=1971, PAY=0.89;
const F2=1781148000;                       // first-loss entry candle
const REC=[1781148120,1781148240,1781148360,1781148480];  // recovery entry candles (every-other)
const STK=[5.50,11.83,25.43,56.95];        // recovery martingale ladder
const BAL_AFTER_FIRST_LOSS=99.72;          // bal after trade2 lost ($102.28 - $2.56)
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const m=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){if(reqMap[p.request_id]!==US500)return;for(const c of p.msg.candles)if(c.to-c.from===60)m.set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let k=0;k<6;k++){ const toK=Math.floor(Date.now()/1000)-k*36000; const rid='x'+(++rn); reqMap[rid]=US500;
    await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:US500,size:60,to:toK,count:600,only_closed:true}}});
    await new Promise(r=>setTimeout(r,150)); }
  await new Promise(r=>setTimeout(r,4000));
  const hhmm=t=>new Date(t*1000).toISOString().slice(11,16);
  // sanity: first loss candle
  const fe=m.get(F2), fn=m.get(F2+60);
  console.log(`\n=== BACKFILL PAPER WIPE with SEQ2 (US500) ===`);
  if(fe!=null&&fn!=null) console.log(`first loss @${hhmm(F2)} HIGHER: ${fe}→${fn} ${fn>fe?'UP (would WIN?!)':'DOWN (LOSS ✓)'}\n`);
  function replay(name, dirs){
    let bal=BAL_AFTER_FIRST_LOSS, recovered=false, lines=[];
    for(let k=0;k<4;k++){ const e=m.get(REC[k]), n=m.get(REC[k]+60);
      if(e==null||n==null){ lines.push(`  r${k+1} no data`); break; }
      const up=n>e, won=(dirs[k]==='HIGHER')===up;
      lines.push(`  r${k+1} @${hhmm(REC[k])} ${dirs[k].padEnd(6)} $${STK[k].toFixed(2).padStart(6)} | ${e}→${n} ${up?'UP':'DN'} | ${won?'WIN ✅':'LOSS'}`);
      if(won){ bal=Math.round((bal+STK[k]*PAY)*100)/100; recovered=true; break; } else { bal=Math.round((bal-STK[k])*100)/100; }
    }
    console.log(`--- ${name} ---`); lines.forEach(l=>console.log(l));
    console.log(`  => ${recovered?'RECOVERED, bal $'+bal.toFixed(2):'WIPED to $'+Math.max(0,bal).toFixed(2)}\n`);
  }
  replay('SEQ1 (actual: H,H,H,H)',  ['HIGHER','HIGHER','HIGHER','HIGHER']);
  replay('SEQ2 (alt: L,H,L,H)',     ['LOWER','HIGHER','LOWER','HIGHER']);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
