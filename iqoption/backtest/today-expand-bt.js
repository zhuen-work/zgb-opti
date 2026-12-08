// Does BB_EXPAND (band-width rising vs 3 bars ago = volatility opening up) help TODAY?
// Population: today's run-3 breakouts in the live entry window K(1.5,2.5]. Split by EXPAND (bwNow>bw3) vs CONTRACT.
// Reports for two gate sets: K+run3 (broad, for sample) and current cfg K+run3+body(2.5,15] (what's live).
// breakeven ~53%. settle M.get(t+60).c vs M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BMIN=2.5, BMAX=15, K=1.5;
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
  // returns {win, expand, body} for a qualifying signal, else null
  const sig=(M,t)=>{
    const cd=M.get(t),nxt=M.get(t+60); const s=win20(M,t); const s3=win20(M,t-3*60);
    if(!cd||!nxt||!s||!s3||s.sd<=0||nxt.c===cd.c)return null;
    const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
    if(!dir||D>K_EXHAUST)return null;
    const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)return null;
    const c2=M.get(t-60); const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const ratio=b2>0?b1/b2:(b1>0?99:1);
    const bwNow=(2*K*s.sd)/s.mean, bw3=(2*K*s3.sd)/s3.mean;
    return {win:(dir==='HIGHER')===(nxt.c>cd.c), expand: bwNow>bw3, body:ratio};
  };
  const KR=[], CFG=[];
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){ if(t<cutoff)continue; const r=sig(M,t); if(!r)continue;
      KR.push(r); if(r.body>BMIN && r.body<=BMAX) CFG.push(r); } }
  const fmt=a=>{const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(0)}% (${w}/${n})`:'  -  ';};
  const rep=(name,arr)=>{
    const exp=arr.filter(x=>x.expand), con=arr.filter(x=>!x.expand);
    console.log(`\n  ${name}  (n=${arr.length})`);
    console.log(`    no-expand (all)   ${fmt(arr)}`);
    console.log(`    EXPAND only       ${fmt(exp)}   <- BB_EXPAND=1 keeps these`);
    console.log(`    contract only     ${fmt(con)}   <- BB_EXPAND=1 drops these`);
    console.log(`    expand keeps ${arr.length?(100*exp.length/arr.length).toFixed(0):0}% of signals`);
  };
  console.log(`\n=== TODAY · does BB_EXPAND help? · last ${HOURS}h · breakeven ~53% ===`);
  rep('K(1.5,2.5] + run3 (broad)', KR);
  rep('+ body(2.5,15] (current live cfg)', CFG);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
