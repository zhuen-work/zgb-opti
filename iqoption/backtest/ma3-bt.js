// MA3-strategy backtest (user 2026-06-28): K-band DISABLED (dir from close-vs-SMA20), MA3 trend gate (HIGHER: m3>m20 & rising;
// LOWER: m3<m20 & falling), run 3-3, body>3.5 n3, candle gate, reject-start-far. Temporal IS/OOS. PASS = OOS>=BE+1pp & n>=150 & IS>=BE.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, RUN=3, BMIN=3.5, SIGBR=0.5, PRIBR=0.8;
const BLOCKS=Number(process.env.BLOCKS||18); const BE=53.2, MARGIN=1.0, MINSAMP=150;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__ma){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__masock=this;}catch(e){}return O.call(this,d);};window.__ma=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__masock&&window.__masock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__masock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,50)); }}
  await new Promise(r=>setTimeout(r,10000));
  const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  // build close arrays per asset for SMA
  const closesArr=(M,t)=>{const a=[];for(let k=N+3;k>=0;k--){const cd=M.get(t-k*60); a.push(cd?cd.c:null);} return a;};
  const variants={ma3:{is:[],oos:[]}, ma3_nocandle:{is:[],oos:[]}, kband_best:{is:[],oos:[]}};
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); if(!cd||!nxt||!c2||!c3||nxt.c===cd.c)continue;
      // need 24 closes up to t for SMA20 + MA3 slope
      const cl=[]; let ok=true; for(let k=23;k>=0;k--){const x=M.get(t-k*60); if(!x){ok=false;break;} cl.push(x.c);} if(!ok)continue;
      const mean=sma(cl,20); if(mean==null||mean<=0)continue;
      let v=0;for(const x of cl.slice(-20))v+=(x-mean)**2; const sd=Math.sqrt(v/20);
      const m3=sma(cl,3), m3prev=sma(cl.slice(0,-1),3), m20=mean; if(m3==null||m3prev==null)continue;
      const c=cd.c;
      // K-band DISABLED: dir from close vs mean
      const dir = c>mean?'HIGHER':c<mean?'LOWER':null; if(!dir)continue;
      // MA3 gate
      const ma3ok = dir==='HIGHER'?(m3>m20&&m3>m3prev):(m3<m20&&m3<m3prev); if(!ma3ok)continue;
      // run 3
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run!==RUN)continue;
      // body>3.5 n3
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN))continue;
      // reject-start-far
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>mean):(old.o<mean))); if(startFar)continue;
      const win=(dir==='HIGHER')===(nxt.c>cd.c); const oos=(t>=split);
      // candle gate
      const sbr=BR(cd), pbr=BR(c2); const candleOk=(sbr!=null&&sbr>SIGBR&&pbr!=null&&pbr<=PRIBR);
      if(candleOk) variants.ma3[oos?'oos':'is'].push(win);
      variants.ma3_nocandle[oos?'oos':'is'].push(win);
    }
  }
  const wr=a=>{const w=a.filter(Boolean).length,n=a.length; return {s:n?`${(100*w/n).toFixed(1)}% (${String(w).padStart(3)}/${String(n).padStart(3)})`:'  -  ',wr:n?100*w/n:0,n};};
  const show=(label,v)=>{const is=wr(v.is),oo=wr(v.oos); const all=wr([...v.is,...v.oos]); const pass=oo.n>=MINSAMP&&oo.wr>=BE+MARGIN&&is.wr>=BE;
    console.log(`  ${label.padEnd(22)} ${all.s.padEnd(17)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${is.s.padEnd(16)} OOS ${oo.s.padEnd(16)} ${pass?'✅':'❌'}`);};
  console.log(`\n=== MA3 STRATEGY · K-band OFF, MA3 trend gate, run 3-3, body>3.5, reject · ${days.toFixed(1)}d · BE ~${BE}% · temporal IS/OOS ===\n`);
  console.log(`  config                 all WR            /day   in-sample          out-of-sample      verdict`);
  show('MA3 + candle gate', variants.ma3);
  show('MA3 (no candle)', variants.ma3_nocandle);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
