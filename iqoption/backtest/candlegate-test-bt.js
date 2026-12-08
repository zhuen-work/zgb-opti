// Candle gate ON vs OFF for cfg: K(1.5,2.5], run 3-4, body(3,12] n3, reject-start-far. Temporal IS/OOS (anti-overfit).
// candle gate = sigBR>0.5 AND priorBR<=0.8. PASS = OOS>=BE+1pp & OOS n>=150 & IS>=BE.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, RUNLO=3, RUNHI=4, BMIN=3, BMAX=12, SIGBR=0.5, PRIBR=0.8;
const BLOCKS=Number(process.env.BLOCKS||18); const BE=53.2, MARGIN=1.0, MINSAMP=150;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__cg){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__cgsock=this;}catch(e){}return O.call(this,d);};window.__cg=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__cgsock&&window.__cgsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__cgsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,50)); }}
  await new Promise(r=>setTimeout(r,10000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const sigs=[];  // {win, candleOk, oos}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<RUNLO||run>RUNHI)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN&&r3<=BMAX))continue;
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean))); if(startFar)continue;
      const sbr=BR(cd), pbr=c2?BR(c2):null; const candleOk=(sbr!=null&&sbr>SIGBR&&pbr!=null&&pbr<=PRIBR);
      sigs.push({win:(dir==='HIGHER')===(nxt.c>cd.c), candleOk, oos:(t>=split)});
    }
  }
  const wr=a=>{const w=a.filter(x=>x.win).length,n=a.length; return {s:n?`${(100*w/n).toFixed(1)}% (${String(w).padStart(3)}/${String(n).padStart(3)})`:'  -  ',wr:n?100*w/n:0,n};};
  const row=(label,filt)=>{const a=sigs.filter(filt); const is=wr(a.filter(x=>!x.oos)), oo=wr(a.filter(x=>x.oos)); const all=wr(a);
    const pass=oo.n>=MINSAMP&&oo.wr>=BE+MARGIN&&is.wr>=BE;
    console.log(`  ${label.padEnd(16)} ${all.s.padEnd(17)} ${(a.length/days).toFixed(0).padStart(4)}/d  IS ${is.s.padEnd(16)} OOS ${oo.s.padEnd(16)} ${pass?'✅':'❌'}`);};
  console.log(`\n=== CANDLE GATE on/off · cfg K1.5-2.5, run 3-4, body(3,12] n3, reject · ${days.toFixed(1)}d · BE ~${BE}% · temporal IS/OOS ===\n`);
  console.log(`  config           all WR            /day   in-sample          out-of-sample      verdict`);
  row('candle OFF', x=>true);
  row('candle ON', x=>x.candleOk);
  row('--> rejected', x=>!x.candleOk);
  console.log('\n  (candle ON = sigBR>0.5 & priorBR<=0.8.)');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
