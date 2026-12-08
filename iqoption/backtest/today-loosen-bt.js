// "Live config too selective" — which gate to loosen/drop? Today's data.
// Holds the body gate (the edge) and sweeps K-window and run to see what adds volume cheapest.
// breakeven ~53%. settle M.get(t+60).c vs M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20;
const HOURS = Number(process.env.HOURS||24);
const BLOCKS = Number(process.env.BLOCKS||8);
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
      await new Promise(r=>setTimeout(r,70)); } }
  await new Promise(r=>setTimeout(r,9000));
  const cutoff=Math.floor(Date.now()/1000)-HOURS*3600;
  const win20=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  // every run>=2 breakout, with its K(σ-dist), run length, bodyRatio, win
  const all=[];
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){ if(t<cutoff)continue;
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60); const s=win20(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+1.0*s.sd?'HIGHER':cd.c<s.mean-1.0*s.sd?'LOWER':null; // capture from 1σ
      if(!dir)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<2)continue;
      const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const ratio=b2>0?b1/b2:(b1>0?99:1);
      all.push({win:(dir==='HIGHER')===(nxt.c>cd.c), D, run, body:ratio}); } }
  const days=HOURS/24;
  const fmt=(v)=>{const a=v.filter(Boolean);const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(0)}% (n=${n}, ${(n/days).toFixed(0)}/day)`:'  -  ';};
  const sel=(kl,kh,rl,rh,bl,bh)=>all.filter(x=>x.D>kl&&x.D<=kh&&x.run>=rl&&x.run<=rh&&x.body>bl&&x.body<=bh);
  console.log(`\n=== TODAY · loosen which gate? · last ${HOURS}h · BE ~53% · body held at (2.5,15] ===\n`);
  console.log('  CURRENT  K(1.5,2.5] run3 body(2.5,15]   '+fmt(sel(1.5,2.5,3,3,2.5,15)));
  console.log('\n  -- loosen K window (run3, body 2.5-15) --');
  console.log('   K(1.25,2.5]   '+fmt(sel(1.25,2.5,3,3,2.5,15)));
  console.log('   K(1,2.5]      '+fmt(sel(1.0,2.5,3,3,2.5,15)));
  console.log('   K(1.5,3]      '+fmt(sel(1.5,3.0,3,3,2.5,15)));
  console.log('   K(1,3]        '+fmt(sel(1.0,3.0,3,3,2.5,15)));
  console.log('   K(1,inf]      '+fmt(sel(1.0,99,3,3,2.5,15)));
  console.log('\n  -- loosen run (K1.5-2.5, body 2.5-15) --');
  console.log('   run 2-2       '+fmt(sel(1.5,2.5,2,2,2.5,15)));
  console.log('   run 2-3       '+fmt(sel(1.5,2.5,2,3,2.5,15)));
  console.log('   run 3-4       '+fmt(sel(1.5,2.5,3,4,2.5,15)));
  console.log('   run 2-4       '+fmt(sel(1.5,2.5,2,4,2.5,15)));
  console.log('\n  -- loosen body floor (K1.5-2.5, run3) --');
  console.log('   body(2,15]    '+fmt(sel(1.5,2.5,3,3,2.0,15)));
  console.log('   body(1.5,15]  '+fmt(sel(1.5,2.5,3,3,1.5,15)));
  console.log('   body(1,15]    '+fmt(sel(1.5,2.5,3,3,1.0,15)));
  console.log('\n  -- combined loosen (K1,3 + run2-3 + body2.5-15) --');
  console.log('   K(1,3] run2-3 '+fmt(sel(1.0,3.0,2,3,2.5,15)));
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
