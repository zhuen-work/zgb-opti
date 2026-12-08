// Clean head-to-head: body>1 vs >1.5 (vs >2 ref) on the SAME data, current cfg
// (BB K(1.5,2.5], run 3-4, candle sigBR>0.5/priorBR<=0.8, reject-start-far, n3 body). BE ~53.2%.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, RUNLO=3, RUNHI=4, SIGBR=0.5, PRIBR=0.8;
const BLOCKS = Number(process.env.BLOCKS||18);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of IDS){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,55)); } }
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  let tMin=Infinity,tMax=-Infinity;
  for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const days=((tMax-tMin)/86400)||1;
  const sigs=[];  // {win, body}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<RUNLO||run>RUNHI)continue;
      const sbr=BR(cd), pbr=c2?BR(c2):null; if(sbr==null||sbr<=SIGBR||pbr==null||pbr>PRIBR)continue;
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean))); if(startFar)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1);
      sigs.push({win:(dir==='HIGHER')===(nxt.c>cd.c), body:r3});
    }
  }
  const rep=(floor)=>{const a=sigs.filter(x=>x.body>floor); const w=a.filter(x=>x.win).length, n=a.length;
    return {wr:n?100*w/n:0, n, w, day:n/days, p45:n/days*0.03125};};
  console.log(`\n=== body>1 vs >1.5 head-to-head · SAME data · ${days.toFixed(1)}d · BE ~53.2% ===`);
  console.log(`(run 3-4, K(1.5,2.5], candle gate, reject-start-far, n3 body — only the body floor varies)\n`);
  console.log(`  floor    winrate        signals   /day    /45m-session   vs >1.5 volume`);
  const base15=rep(1.5);
  for(const fl of [2,1.5,1]){ const r=rep(fl);
    const volx=(r.n/base15.n).toFixed(2);
    console.log(`  body>${fl}${fl===1?'  ':fl===2?'  ':' '}  ${r.wr.toFixed(1)}% (${r.w}/${r.n})   ${String(r.n).padStart(4)}   ${r.day.toFixed(1).padStart(5)}   ${r.p45.toFixed(2).padStart(5)}        ${fl===1.5?'1.00x (base)':volx+'x'}`);
  }
  // marginal band 1<body<=1.5 (what >1 adds over >1.5)
  const band=sigs.filter(x=>x.body>1&&x.body<=1.5); const bw=band.filter(x=>x.win).length;
  console.log(`\n  the EXTRA signals >1 adds over >1.5 (body band 1–1.5): ${band.length?(100*bw/band.length).toFixed(1):'-'}% (${bw}/${band.length})  ${(band.length/days).toFixed(1)}/day`);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
