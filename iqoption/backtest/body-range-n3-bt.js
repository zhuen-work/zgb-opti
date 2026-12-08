// Sweep body-ratio buckets under K(1.5,2.5] + run 3-3, 9 assets. Shows WR per body bucket → which range (if any) has edge.
// body = signal body / 1 prior (n=2), settled-candle approx. breakeven 53.2%. IS/OOS 60/40.
const { chromium } = require('playwright-core');
const ASSETS = {77:'EUR/GBP',79:'EUR/JPY',84:'GBP/JPY',1857:'XAUUSD',2045:'FR40',2048:'AUS200',2188:'USD/DOP',2299:'USD/COP',2432:'USD/MYR'};
const IDS=Object.keys(ASSETS).map(Number);
const N=20, KFLOOR=1.5, KEXH=2.5, BLOCKS=10;
const BUCKETS=[[0,0.05],[0.05,0.2],[0.2,0.5],[0.5,1.0],[1.0,2.0],[2.0,1e9]];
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
  const SIG=[];
  for(const id of IDS){const M=got[id];if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),c2=M.get(t-60),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+KFLOOR*s.sd?'HIGHER':cd.c<s.mean-KFLOOR*s.sd?'LOWER':null;
      if(!dir||D>KEXH)continue;
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;
      const c3=M.get(t-120); if(!c3)continue; const b1=Math.abs(cd.c-cd.o); const bm=(Math.abs(c2.c-c2.o)+Math.abs(c3.c-c3.o))/2; const ratio=bm>0?b1/bm:(b1>0?99:1);
      SIG.push({t,ratio,win:(dir==='HIGHER')===(nxt.c>cd.c)});
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log(`\n=== body-range sweep N3 · K(1.5,2.5] · run 3-3 · ${days}d · ${SIG.length} sigs · breakeven 53.2% (body=settled approx) ===\n`);
  console.log(`  body bucket     IS WR (n)         OOS WR (n)        ALL WR (n)`);
  for(const [lo,hi] of BUCKETS){const a=agg(SIG.filter(s=>s.ratio>lo&&s.ratio<=hi));
    const lab=`(${lo},${hi>=1e9?'∞':hi}]`;
    console.log(`  ${lab.padEnd(13)} ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(3)})  ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(3)})  ${pc(a.all).padStart(6)}±${ci(a.all)} (${String(a.all[1]).padStart(3)})`);}
  const all=agg(SIG);
  console.log(`  ${'(0,∞) all'.padEnd(13)} ${pc(all.is).padStart(6)} (${String(all.is[1]).padStart(3)})  ${pc(all.oos).padStart(6)} (${String(all.oos[1]).padStart(3)})  ${pc(all.all).padStart(6)}±${ci(all.all)} (${String(all.all[1]).padStart(3)})`);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
