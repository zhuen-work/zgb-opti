// cfg sweep on TODAY's data only: would a different run / K-band / body / candle-gate / reject setting have done better?
// Single-lever changes from the current base (run3-3, K1.5-2.5, body>2, candle sigBR>0.5/priorBR<=0.8, reject ON). ⚠️ today-only = overfit.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5;
const SINCE = Math.floor(Date.now()/1000) - 16*3600;  // ~today's session
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__cs){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__cssock=this;}catch(e){}return O.call(this,d);};window.__cs=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__cssock&&window.__cssock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__cssock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  const now=Math.floor(Date.now()/1000); let rid=0;
  for(let blk=0;blk<3;blk++){const to=now-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,45)); }}
  await new Promise(r=>setTimeout(r,10000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  const C=[];  // candidates: {win, run, K, body, sbr, pbr, startFar}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      if(t+60 < SINCE) continue;
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<2)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1);
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean)));
      C.push({win:(dir==='HIGHER')===(nxt.c>cd.c), run, K:D, body:r3, sbr:BR(cd), pbr:(c2?BR(c2):null), startFar});
    }
  }
  const fmt=a=>{const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(1)}% (${String(w).padStart(2)}/${String(n).padStart(3)})`:'  -  ';};
  // base gates
  const gRun=(c,lo,hi)=>c.run>=lo&&(hi<=0||c.run<=hi);
  const gK=(c,lo,hi)=>c.K>lo&&c.K<=hi;
  const gBody=(c,fl)=>c.body>fl;
  const gCandle=c=>c.sbr!=null&&c.sbr>0.5&&c.pbr!=null&&c.pbr<=0.8;
  const gReject=c=>!c.startFar;
  const base=c=>gRun(c,3,3)&&gK(c,1.5,2.5)&&gBody(c,2)&&gCandle(c)&&gReject(c);
  const ap=(extra)=>C.filter(extra);
  const days=((now-SINCE)/86400).toFixed(1);
  console.log(`\n=== TODAY-ONLY cfg sweep (${days}d window, ${C.length} raw run>=2 candidates) · BE ~53% · single-lever from base ===`);
  console.log(`BASE (run3-3,K1.5-2.5,body>2,candle,reject): ${fmt(ap(base))}\n`);
  const sweep=(label,fn)=>console.log(`  ${label.padEnd(34)} ${fmt(ap(fn))}`);
  console.log('-- RUN (others=base) --');
  for(const [lo,hi,l] of [[3,3,'run 3-3*'],[3,4,'run 3-4'],[3,5,'run 3-5'],[3,0,'run 3+'],[2,4,'run 2-4']]) sweep(l, c=>gRun(c,lo,hi)&&gK(c,1.5,2.5)&&gBody(c,2)&&gCandle(c)&&gReject(c));
  console.log('-- K-BAND (others=base) --');
  for(const [lo,hi,l] of [[1.5,2.5,'K 1.5-2.5*'],[1.5,2.0,'K 1.5-2.0'],[2.0,2.5,'K 2.0-2.5'],[1.5,3.0,'K 1.5-3.0'],[1.25,2.5,'K 1.25-2.5']]) sweep(l, c=>gRun(c,3,3)&&gK(c,lo,hi)&&gBody(c,2)&&gCandle(c)&&gReject(c));
  console.log('-- BODY floor (others=base) --');
  for(const fl of [0,1,1.5,2,2.5,3]) sweep('body>'+fl+(fl===2?'*':''), c=>gRun(c,3,3)&&gK(c,1.5,2.5)&&gBody(c,fl)&&gCandle(c)&&gReject(c));
  console.log('-- CANDLE GATE / REJECT (others=base) --');
  sweep('candle gate OFF', c=>gRun(c,3,3)&&gK(c,1.5,2.5)&&gBody(c,2)&&gReject(c));
  sweep('candle gate ON*', c=>base(c));
  sweep('reject OFF', c=>gRun(c,3,3)&&gK(c,1.5,2.5)&&gBody(c,2)&&gCandle(c));
  sweep('reject ON*', c=>base(c));
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
