// Does candle TYPE (full-body vs wicked) affect WR today? body/range ratio (BR) = |close-open| / (high-low).
// BR ~1 = full body (marubozu, conviction); BR low = long wicks (rejection). Captures high/low (min/max) from the feed.
// Population: today's run-3 breakouts K(1.5,2.5] (broad, for sample). Buckets: signal candle BR, prior candle BR, and combined.
// breakeven ~53%. settle M.get(t+60).c vs M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5;
const HOURS = Number(process.env.HOURS||24);
const BLOCKS = Number(process.env.BLOCKS||8);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of IDS){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,70)); } }
  await new Promise(r=>setTimeout(r,9000));
  const cutoff=Math.floor(Date.now()/1000)-HOURS*3600;
  const win20=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const sigs=[]; let noHL=0,tot=0;
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){ if(t<cutoff)continue;
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60); const s=win20(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;
      tot++; const sbr=BR(cd), pbr=c2?BR(c2):null; if(sbr==null){noHL++;continue;}
      const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const bodyRatio=b2>0?b1/b2:(b1>0?99:1);
      sigs.push({win:(dir==='HIGHER')===(nxt.c>cd.c), sbr, pbr, bodyRatio}); } }
  const fmt=a=>{const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(0)}% (${w}/${n})`:'  -  ';};
  const seg=(arr,key,lo,hi)=>arr.filter(x=>x[key]!=null && x[key]>lo && x[key]<=hi);
  console.log(`\n=== TODAY · candle TYPE (full-body vs wick) · K(1.5,2.5]+run3 · last ${HOURS}h · BE ~53% · n=${sigs.length}${noHL?` (skipped ${noHL} w/o high-low)`:''} ===`);
  console.log('\n  SIGNAL candle body/range (BR):  [BR~1 = full body, low = wicked]');
  for(const [lo,hi,l] of [[0,0.33,'wicked (0,.33]'],[0.33,0.66,'mid   (.33,.66]'],[0.66,0.9,'solid (.66,.9]'],[0.9,1.01,'FULL  (.9,1]']])
    console.log(`    ${l.padEnd(16)} ${fmt(seg(sigs,'sbr',lo,hi))}`);
  console.log('\n  PRIOR candle body/range:');
  for(const [lo,hi,l] of [[0,0.33,'wicked (0,.33]'],[0.33,0.66,'mid   (.33,.66]'],[0.66,0.9,'solid (.66,.9]'],[0.9,1.01,'FULL  (.9,1]']])
    console.log(`    ${l.padEnd(16)} ${fmt(seg(sigs,'pbr',lo,hi))}`);
  console.log('\n  SIGNAL + PRIOR combined:');
  const both=sigs.filter(x=>x.sbr!=null&&x.pbr!=null);
  console.log(`    both FULL (>.66)     ${fmt(both.filter(x=>x.sbr>0.66&&x.pbr>0.66))}`);
  console.log(`    sig full, prior not  ${fmt(both.filter(x=>x.sbr>0.66&&x.pbr<=0.66))}`);
  console.log(`    sig wicked (<.66)    ${fmt(both.filter(x=>x.sbr<=0.66))}`);
  // ---- VOLUME CUT of the candle-type combo (sig BR>.66 AND prior BR<=.66) ----
  const ctGate = x => x.sbr!=null && x.pbr!=null && x.sbr>0.66 && x.pbr<=0.66;
  const cfg = sigs.filter(x=>x.bodyRatio>2.5 && x.bodyRatio<=15);          // current live body gate
  const broadKept = sigs.filter(ctGate), cfgKept = cfg.filter(ctGate);
  console.log('\n  ---- VOLUME CUT (candle-type combo: sig solid >.66 + prior not-full <=.66) ----');
  console.log(`    on K+run3 broad:     ${broadKept.length}/${sigs.length} kept = ${(100*broadKept.length/sigs.length).toFixed(0)}%  ${fmt(broadKept)}`);
  console.log(`    on live cfg body(2.5,15]: ${cfgKept.length}/${cfg.length} kept = ${cfg.length?(100*cfgKept.length/cfg.length).toFixed(0):0}%  ${fmt(cfgKept)}   (${cfgKept.length} trades/24h)`);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
