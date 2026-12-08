// Backtest run 2-2 vs 3-3 under the full config: K(1.5,2.5], body(0.05,0.5] (2-candle), 9 assets. breakeven 53.2%.
// settle M.get(t+60).c vs strike M.get(t).c. IS/OOS 60/40. Body is settled-candle approx (consistent across both).
const { chromium } = require('playwright-core');
const ASSETS = {77:'EUR/GBP',79:'EUR/JPY',84:'GBP/JPY',1857:'XAUUSD',2045:'FR40',2048:'AUS200',2188:'USD/DOP',2299:'USD/COP',2432:'USD/MYR'};
const IDS=Object.keys(ASSETS).map(Number);
const N=20, KFLOOR=1.5, KEXH=2.5, BMIN=0.05, BMAX=0.5, BLOCKS=10;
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
  const days=((tMax-tMin)/86400).toFixed(1); const split=tMin+(tMax-tMin)*0.6;
  const SIG2=[], SIG3=[], SIG23=[];
  for(const id of IDS){const M=got[id];if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),c2=M.get(t-60),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+KFLOOR*s.sd?'HIGHER':cd.c<s.mean-KFLOOR*s.sd?'LOWER':null;
      if(!dir||D>KEXH)continue;                                  // K in (1.5, 2.5]
      const b1=Math.abs(cd.c-cd.o),b2=Math.abs(c2.c-c2.o); const ratio=b2>0?b1/b2:(b1>0?99:1);
      if(!(ratio>BMIN&&ratio<=BMAX))continue;                    // body (0.05, 0.5]
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want);
      const rec={t,win:(dir==='HIGHER')===(nxt.c>cd.c)};
      if(run===2)SIG2.push(rec); if(run===3)SIG3.push(rec); if(run>=2&&run<=3)SIG23.push(rec);
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log(`\n=== run 2-2 vs 3-3 · K(1.5,2.5] · body(0.05,0.5] · ${days}d · 9 assets · breakeven 53.2% ===\n`);
  console.log(`  config      IS WR (n)          OOS WR (n)         ALL WR (n)          sig/day`);
  for(const [lab,arr] of [['run 2-2',SIG2],['run 3-3',SIG3],['run 2-3',SIG23]]){const a=agg(arr);
    console.log(`  ${lab}     ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(3)})  ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(3)})  ${pc(a.all).padStart(6)}±${ci(a.all)} (${String(a.all[1]).padStart(3)})   ${(a.all[1]/(days||1)).toFixed(1)}`);}
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
