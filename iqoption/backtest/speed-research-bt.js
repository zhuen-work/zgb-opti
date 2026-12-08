// SPEED research: how many SIGNALS/day does the current cfg produce on the new roster, and what does each
// loosening lever buy (signals/day) vs cost (WR)? Signal availability is the speed ceiling — the bot fills ~1/min max.
// Current cfg: BB, K(1.5,2.5], run 3-4, body(2,inf] n3, candle sigBR>0.5/priorBR<=0.8, reject-start-far ON. BE ~53%.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2188:'USD/DOP',1941:'ETH/USD',76:'EUR/USD',1857:'XAUUSD',1973:'US30',2270:'BTC/USD',1971:'US500',2048:'AUS200'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5;
const BLOCKS = Number(process.env.BLOCKS||18);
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
      await new Promise(r=>setTimeout(r,60)); } }
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  let tMin=Infinity,tMax=-Infinity, totalCandles=0;
  for(const id of IDS){const M=got[id];if(!M)continue;totalCandles+=M.size;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const days=((tMax-tMin)/86400)||1;
  // collect ALL run>=2 breakout candidates with their features, then apply gates as filters
  const cands=[];
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<2)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1);
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean)));
      const sbr=BR(cd), pbr=c2?BR(c2):null;
      cands.push({win:(dir==='HIGHER')===(nxt.c>cd.c), run, body:r3, startFar, sbr, pbr});
    }
  }
  const fmt=a=>{const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(1)}% (${String(n).padStart(4)})`:'   -   ';};
  const perDay=a=>`${(a.length/days).toFixed(1)}/day`;
  const per45=a=>`${(a.length/days*0.03125).toFixed(2)}/45m`;  // signals per 45-min window (45/1440 of a day)
  // gate fns
  const gRun=(c,lo,hi)=>c.run>=lo&&(hi<=0||c.run<=hi);
  const gBody=(c,lo)=>c.body>lo;
  const gCandle=c=>c.sbr!=null&&c.sbr>0.5&&c.pbr!=null&&c.pbr<=0.8;
  const gReject=c=>!c.startFar;
  const apply=(arr,fns)=>arr.filter(c=>fns.every(f=>f(c)));
  const CUR=[c=>gRun(c,3,4), c=>gBody(c,2), gCandle, gReject];
  console.log(`\n=== SPEED RESEARCH · new roster (9) · ${days.toFixed(1)}d · ${totalCandles} candles · BE ~53% ===`);
  console.log(`(signals/45m = how many entries available per 45-min session window; bot fills ~1/min max)\n`);
  const cur=apply(cands,CUR);
  console.log(`CURRENT cfg (run3-4, body>2, candle, reject)   ${fmt(cur)}   ${perDay(cur)}   ${per45(cur)}`);
  console.log(`\n-- single-lever loosenings (each vs current, one change at a time) --`);
  const variants=[
    ['run 3->uncap (3+)',        [c=>gRun(c,3,0),  c=>gBody(c,2), gCandle, gReject]],
    ['run min 3->2 (2-4)',       [c=>gRun(c,2,4),  c=>gBody(c,2), gCandle, gReject]],
    ['run min 3->2 uncap (2+)',  [c=>gRun(c,2,0),  c=>gBody(c,2), gCandle, gReject]],
    ['body >2 -> >1.5',          [c=>gRun(c,3,4),  c=>gBody(c,1.5),gCandle, gReject]],
    ['body >2 -> >1',            [c=>gRun(c,3,4),  c=>gBody(c,1),  gCandle, gReject]],
    ['body >2 -> none',          [c=>gRun(c,3,4),  c=>gBody(c,0),  gCandle, gReject]],
    ['candle gate OFF',          [c=>gRun(c,3,4),  c=>gBody(c,2),           gReject]],
    ['reject-start-far OFF',     [c=>gRun(c,3,4),  c=>gBody(c,2),  gCandle          ]],
  ];
  for(const [label,fns] of variants){ const a=apply(cands,fns); console.log(`  ${label.padEnd(26)} ${fmt(a)}   ${perDay(a)}   ${per45(a)}`); }
  console.log(`\n-- stacked "FAST" configs (multiple loosenings) --`);
  const fasts=[
    ['run2-4 + body>1.5',                 [c=>gRun(c,2,4),  c=>gBody(c,1.5),gCandle, gReject]],
    ['run2+ + body>1.5',                  [c=>gRun(c,2,0),  c=>gBody(c,1.5),gCandle, gReject]],
    ['run2+ + body>1.5 + no candle',      [c=>gRun(c,2,0),  c=>gBody(c,1.5),         gReject]],
    ['run2+ + body>1 + no candle + no rej',[c=>gRun(c,2,0), c=>gBody(c,1)                     ]],
  ];
  for(const [label,fns] of fasts){ const a=apply(cands,fns); console.log(`  ${label.padEnd(38)} ${fmt(a)}   ${perDay(a)}   ${per45(a)}`); }
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
