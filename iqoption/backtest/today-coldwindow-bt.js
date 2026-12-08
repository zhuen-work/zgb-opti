// Was the 6-loss streak (13:16-14:10 UTC) a market-wide COLD window? Reproduce BB signals across all 18 assets,
// bucket win rate by UTC hour, then zoom into 13:00-14:30 (the streak + what a 15-min-cooldown resume would have hit).
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, RUNLO=3, RUNHI=5, BMIN=1;  // moderate gates for a representative, well-sampled read
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__cw){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__cwsock=this;}catch(e){}return O.call(this,d);};window.__cw=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__cwsock&&window.__cwsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__cwsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  const now=Math.floor(Date.now()/1000); let rid=0;
  for(let blk=0;blk<3;blk++){const to=now-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,45)); }}
  await new Promise(r=>setTimeout(r,10000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  const hh=t=>{const d=new Date((t+60)*1000); return String(d.getUTCHours()).padStart(2,'0')+':'+String(d.getUTCMinutes()).padStart(2,'0');};
  const byHour={}; const zoom=[];
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<RUNLO||run>RUNHI)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN))continue;
      const win=(dir==='HIGHER')===(nxt.c>cd.c);
      const closeT=t+60; const d=new Date(closeT*1000); const hr=d.getUTCHours();
      (byHour[hr]=byHour[hr]||{w:0,n:0}); byHour[hr].n++; if(win)byHour[hr].w++;
      // zoom: 13:00-14:30 UTC today
      if(closeT>=now-86400 && hr>=12 && hr<=14){ zoom.push({closeT, t:hh(t), asset:ASSETS[id], dir, win, run, body:r3.toFixed(2), K:D.toFixed(2)}); }
    }
  }
  console.log(`\n=== TODAY signal WR by UTC hour (all 18 assets, K1.5-2.5/run3-5/body>1) ===`);
  for(const hr of Object.keys(byHour).map(Number).sort((a,b)=>a-b)){const o=byHour[hr]; const bar='#'.repeat(Math.round(100*o.w/o.n/5)); console.log(`  ${String(hr).padStart(2,'0')}:00 UTC  ${(100*o.w/o.n).toFixed(0).padStart(3)}% (${String(o.w).padStart(2)}/${String(o.n).padStart(2)})  ${bar}`);}
  console.log(`\n=== ZOOM 12:00-14:59 UTC (the streak window) · every qualifying signal ===`);
  zoom.sort((a,b)=>a.closeT-b.closeT);
  let ww=0; for(const z of zoom){ if(z.win)ww++; console.log(`  ${z.t}  ${z.asset.padEnd(9)} ${z.dir.padEnd(6)} ${z.win?'WIN ':'LOSS'}  run${z.run} body${z.body} K${z.K}`);}
  console.log(`  --- window WR: ${zoom.length?(100*ww/zoom.length).toFixed(0):'-'}% (${ww}/${zoom.length}) ---`);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
