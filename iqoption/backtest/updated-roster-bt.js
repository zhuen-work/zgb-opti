// Backtest the UPDATED panel roster (from 2026-06-22 screenshot) with the live staged config:
//   K floor 1.5σ, exhaust 2.5 (reject D>2.5), run exactly 3, body (0.05,1] over n2 (signal/1prior).
// Roster: +SOL/USD 1978 (was blocklisted), -EUR/GBP 77, -GBP/JPY 84 vs the live ASSETS set.
// breakeven 53.2%. settle M.get(t+60).c vs strike M.get(t).c. IS=first 60% / OOS=last 40%.
// Prints TWO numbers per asset: FULL cfg (with body gate) and K+run only (body is a noisy recompute).
const { chromium } = require('playwright-core');
const ASSETS = {79:'EUR/JPY',1857:'XAUUSD',1978:'SOL/USD',2045:'FR40',2048:'AUS200',2188:'USD/DOP',2299:'USD/COP',2431:'USD/SAR',2432:'USD/MYR'};
const NEW = new Set([1978,2431]); // newly added this roster
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BODY_MIN=0.05, BODY_MAX=1.0; // body (0.05,1]
const BLOCKS = Number(process.env.BLOCKS||12);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of IDS){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,80)); } }
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  let tMin=Infinity,tMax=-Infinity;
  for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400).toFixed(1);
  const perFull={}, perKR={}, ALLF=[], ALLK=[];
  for(const id of IDS){ const M=got[id]; perFull[id]=[]; perKR[id]=[]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),c2=M.get(t-60),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;
      const rec={t,win:(dir==='HIGHER')===(nxt.c>cd.c)};
      perKR[id].push(rec); ALLK.push(rec); // K+run only
      const b1=Math.abs(cd.c-cd.o),b2=Math.abs(c2.c-c2.o); const ratio=b2>0?b1/b2:(b1>0?99:1);
      if(!(ratio>BODY_MIN && ratio<=BODY_MAX))continue; // body (0.05,1]
      perFull[id].push(rec); ALLF.push(rec);
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log('\n=== UPDATED ROSTER · K(1.5,2.5]σ, run3, body(0.05,1]×n2 · '+days+'d · breakeven 53.2% ===\n');
  console.log('  asset        FULL cfg WR (n)        K+run only WR (n)     sig/day');
  for(const id of IDS){ const f=agg(perFull[id]), kr=agg(perKR[id]); const star=NEW.has(id)?' ← NEW':'';
    console.log('  '+ASSETS[id].padEnd(9)+'  '+pc(f.all).padStart(6)+'±'+ci(f.all)+' ('+String(f.all[1]).padStart(3)+')    '+pc(kr.all).padStart(6)+'±'+ci(kr.all)+' ('+String(kr.all[1]).padStart(3)+')    '+(kr.all[1]/(days||1)).toFixed(1)+star); }
  const F=agg(ALLF), K=agg(ALLK);
  console.log('\n  FULL cfg   IS '+pc(F.is)+' ('+F.is[1]+')   OOS '+pc(F.oos)+' ('+F.oos[1]+')   ALL '+pc(F.all)+'±'+ci(F.all)+' ('+F.all[1]+')');
  console.log('  K+run only IS '+pc(K.is)+' ('+K.is[1]+')   OOS '+pc(K.oos)+' ('+K.oos[1]+')   ALL '+pc(K.all)+'±'+ci(K.all)+' ('+K.all[1]+')   '+(K.all[1]/(days||1)).toFixed(0)+'/day\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
