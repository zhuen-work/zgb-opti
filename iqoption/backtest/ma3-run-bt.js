// RUN-length sweep for the MA3 strategy: K-band off, MA3 trend gate, body>3.5, reject, NO candle gate. Temporal IS/OOS.
// PASS = OOS>=BE+1pp & OOS n>=150 & IS>=BE.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, BMIN=3.5;
const BLOCKS=Number(process.env.BLOCKS||18); const BE=53.2, MARGIN=1.0, MINSAMP=150;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__mr){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__mrsock=this;}catch(e){}return O.call(this,d);};window.__mr=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__mrsock&&window.__mrsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__mrsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,50)); }}
  await new Promise(r=>setTimeout(r,10000));
  const sma=(a,n)=>a.length<n?null:a.slice(-n).reduce((x,y)=>x+y,0)/n;
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const sigs=[];  // {win, run, oos}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); if(!cd||!nxt||!c2||!c3||nxt.c===cd.c)continue;
      const cl=[]; let ok=true; for(let k=23;k>=0;k--){const x=M.get(t-k*60); if(!x){ok=false;break;} cl.push(x.c);} if(!ok)continue;
      const mean=sma(cl,20); if(mean==null||mean<=0)continue;
      const m3=sma(cl,3), m3prev=sma(cl.slice(0,-1),3), m20=mean; if(m3==null||m3prev==null)continue;
      const c=cd.c; const dir=c>mean?'HIGHER':c<mean?'LOWER':null; if(!dir)continue;
      const ma3ok=dir==='HIGHER'?(m3>m20&&m3>m3prev):(m3<m20&&m3<m3prev); if(!ma3ok)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<2)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN))continue;
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>mean):(old.o<mean))); if(startFar)continue;
      sigs.push({win:(dir==='HIGHER')===(nxt.c>cd.c), run, oos:(t>=split)});
    }
  }
  const wr=a=>{const w=a.filter(x=>x.win).length,n=a.length; return {s:n?`${(100*w/n).toFixed(1)}% (${String(w).padStart(3)}/${String(n).padStart(3)})`:'  -  ',wr:n?100*w/n:0,n};};
  const row=(label,lo,hi)=>{const a=sigs.filter(x=>x.run>=lo&&(hi<=0||x.run<=hi)); const is=wr(a.filter(x=>!x.oos)),oo=wr(a.filter(x=>x.oos)); const all=wr(a);
    const pass=oo.n>=MINSAMP&&oo.wr>=BE+MARGIN&&is.wr>=BE;
    console.log(`  ${label.padEnd(8)} ${all.s.padEnd(17)} ${(a.length/days).toFixed(0).padStart(4)}/d  IS ${is.s.padEnd(16)} OOS ${oo.s.padEnd(16)} ${pass?'✅':'❌'}`);};
  console.log(`\n=== MA3 strategy · RUN sweep (K-band off, MA3 gate, body>3.5, reject, no candle) · ${days.toFixed(1)}d · BE ~${BE}% · temporal IS/OOS ===\n`);
  console.log(`  run      all WR            /day   in-sample          out-of-sample      verdict`);
  row('3-3 *',3,3); row('3-4',3,4); row('3-5',3,5); row('3+',3,0); row('2-2',2,2); row('2-3',2,3); row('2-4',2,4); row('2+',2,0); row('4+',4,0);
  console.log('\n  * = current.');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
