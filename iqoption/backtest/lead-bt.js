// LEAD backtest: does the sub-candle entry/exit timing (LEAD sec before the candle boundary) affect win rate?
// Fetch 1s candles (precise spot at any second) + 60s candles (signal detection). For each BB signal at boundary T,
// win_L = (dir HIGHER) == (spot(T+60-L) > spot(T-L)). Signals held constant (loose gates) to isolate the timing effect.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, RUNLO=3, RUNHI=5, BMIN=1;  // loose gates for sample size
const HRS = Number(process.env.HRS||3);                 // hours of 1s data
const LEADS=[0,0.5,1,2,3,5];
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const c60={}, c1={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name!=='candles'||!p.msg||!Array.isArray(p.msg.candles))return; const meta=reqMap[p.request_id]; if(!meta)return; const [id,kind]=meta; const store=kind==='60'?c60:c1; if(!store[id])store[id]=new Map(); for(const c of p.msg.candles){const sz=c.to-c.from; if((kind==='60'&&sz===60)||(kind==='1'&&sz===1)){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; store[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__lb){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__lbsock=this;}catch(e){}return O.call(this,d);};window.__lb=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__lbsock&&window.__lbsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__lbsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  const now=Math.floor(Date.now()/1000);
  let rid=0;
  // 60s candles: ~10h for signal context
  for(let blk=0;blk<6;blk++){const to=now-blk*36000; for(const id of IDS){const r='s'+(++rid); reqMap[r]=[id,'60']; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,45)); }}
  // 1s candles: last HRS hours (600s per request)
  const blks1=Math.ceil(HRS*3600/600);
  for(let blk=0;blk<blks1;blk++){const to=now-blk*600; for(const id of IDS){const r='f'+(++rid); reqMap[r]=[id,'1']; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:1,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,40)); }}
  await new Promise(r=>setTimeout(r,12000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  // spot at second ts via 1s candle close; interpolate for fractional
  const spot=(M1,ts)=>{const f=Math.floor(ts); const a=M1.get(f); if(a)return a.c; for(let d=1;d<=3;d++){const u=M1.get(f-d); if(u)return u.c;} return null;};
  let cov1=Infinity,cov1b=-Infinity;
  for(const id of IDS){const M=c1[id];if(!M)continue;for(const f of M.keys()){if(f<cov1)cov1=f;if(f>cov1b)cov1b=f;}}
  const tally={}; for(const L of LEADS)tally[L]={w:0,n:0};
  let sigs=0;
  for(const id of IDS){ const M=c60[id], M1=c1[id]; if(!M||!M1)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      if(t+55 < cov1 || t+120 > cov1b) continue;   // need 1s coverage: entry window (t+60-5) .. settle(t+120)
      const cd=M.get(t),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!c2||!c3||!s||s.sd<=0)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<RUNLO||run>RUNHI)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN))continue;
      sigs++;
      // bot enters at the signal-candle CLOSE (t+60) minus LEAD, option settles over the NEXT candle (close t+120) minus LEAD
      for(const L of LEADS){ const en=spot(M1,t+60-L), ex=spot(M1,t+120-L); if(en==null||ex==null||ex===en)continue;
        tally[L].n++; if((dir==='HIGHER')===(ex>en))tally[L].w++; }
    }
  }
  const days=((cov1b-cov1)/86400);
  console.log(`\n=== LEAD timing backtest · 1s data ${(HRS).toFixed(1)}h (${((cov1b-cov1)/3600).toFixed(1)}h actual) · ${sigs} signals (loose gates) ===`);
  console.log(`win_L = entry spot(T-L) vs settle spot(T+60-L). Signals held constant — isolates the LEAD timing effect.\n`);
  console.log(`  LEAD   winrate`);
  for(const L of LEADS){const o=tally[L]; console.log(`  ${String(L).padEnd(4)}  ${o.n?`${(100*o.w/o.n).toFixed(1)}% (${o.w}/${o.n})`:'  -  '}`);}
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
