// Backtest the OPP fade: breakouts with K>3σ AND body>2x AND run 3-3 (same gates as original, exhaust/body bypassed).
// Compare MOMENTUM WR (enter WITH breakout) vs FADE/OPP WR (enter OPPOSITE). breakeven 53.2%. 9-asset list.
const { chromium } = require('playwright-core');
const ASSETS = {77:'EUR/GBP',79:'EUR/JPY',84:'GBP/JPY',1857:'XAUUSD',2045:'FR40',2048:'AUS200',2188:'USD/DOP',2299:'USD/COP',2432:'USD/MYR'};
const IDS=Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, OPP_K=3, OPP_BODY=2, BLOCKS=10;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__b){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__bsock=this;}catch(e){}return O.call(this,d);};window.__b=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__bsock&&window.__bsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of IDS){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__bsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,80));}}
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const days=((tMax-tMin)/86400).toFixed(1);
  let momW=0,n=0; const perA={};
  for(const id of IDS){const M=got[id];if(!M)continue; perA[id]=[0,0];
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),c2=M.get(t-60),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D<=OPP_K)continue;                                  // OPP needs D>3
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;   // run 3-3 (original rule)
      const b1=Math.abs(cd.c-cd.o),b2=Math.abs(c2.c-c2.o); const ratio=b2>0?b1/b2:(b1>0?99:1);
      if(ratio<=OPP_BODY)continue;                                 // OPP needs body>2
      const momWin=(dir==='HIGHER')===(nxt.c>cd.c);                // momentum (with breakout)
      if(momWin)momW++; n++; perA[id][momWin?0:1]++;
    }
  }
  const pct=x=>n?(100*x/n).toFixed(1)+'%':'-';
  console.log(`\n=== OPP fade backtest · K>3σ + body>2x + run 3-3 · ${days}d · 9 assets · breakeven 53.2% ===\n`);
  console.log(`  qualifying signals: ${n}  (${(n/(days||1)).toFixed(1)}/day)`);
  console.log(`  MOMENTUM (enter WITH breakout):  ${pct(momW)} (${momW}/${n})`);
  console.log(`  FADE / OPP (enter OPPOSITE):     ${pct(n-momW)} (${n-momW}/${n})`);
  const ci=n?(1.96*Math.sqrt(((n-momW)/n)*(momW/n)/n)*100).toFixed(1):'0';
  console.log(`  → OPP WR ${pct(n-momW)} ±${ci}  ${(n-momW)/n>0.532?'✅ clears breakeven':'❌ under breakeven'}\n`);
  console.log(`  per-asset (mom W / fade W):`);
  for(const id of IDS){const[w,l]=perA[id]; if(w+l>0) console.log(`    ${ASSETS[id].padEnd(8)} fade ${(w+l)?(100*l/(w+l)).toFixed(0):'-'}% (${l}/${w+l})`);}
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
