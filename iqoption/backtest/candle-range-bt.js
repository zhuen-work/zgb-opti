// Sweep the candle-gate thresholds on current cfg (BB, K1.5-2.5, run3-4, body(1.5,15] n3, reject-startfar ON).
// candle = signal BR > SIGMIN (solid) AND prior BR <= PRIMAX (not full). Current = 0.5 / 0.66. breakeven ~53%.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BMIN=1.5, BMAX=15, RUNLO=3, RUNHI=4;
const BLOCKS = Number(process.env.BLOCKS||12);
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
      await new Promise(r=>setTimeout(r,70)); } }
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const BR=cd=>{const rng=(cd.hi!=null&&cd.lo!=null)?(cd.hi-cd.lo):null; if(rng==null||rng<=0)return null; return Math.abs(cd.c-cd.o)/rng;};
  const bodyOf=cd=>Math.abs(cd.c-cd.o);
  let tMin=Infinity,tMax=-Infinity;
  for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const days=((tMax-tMin)/86400).toFixed(1);
  const sigs=[];  // {win, sbr, pbr}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<RUNLO||run>RUNHI)continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN && r3<=BMAX))continue;
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean))); if(startFar)continue;
      const sbr=BR(cd), pbr=c2?BR(c2):null; if(sbr==null||pbr==null)continue;
      sigs.push({win:(dir==='HIGHER')===(nxt.c>cd.c), sbr, pbr});
    }
  }
  const fmt=a=>{const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(1)}% (${String(n).padStart(3)})`:'  -  ';};
  const gate=(sm,pm)=>sigs.filter(x=>x.sbr>sm && x.pbr<=pm);
  console.log(`\n=== Candle-gate threshold sweep · current cfg · ${days}d · BE ~53% · base n=${sigs.length} ===`);
  console.log(`\n  -- sigBR floor (priorBR cap fixed 0.66) --`);
  for(const sm of [0,0.3,0.4,0.5,0.6,0.7]) console.log(`   sigBR>${sm}   ${fmt(gate(sm,0.66))}${sm===0.5?'  <- current':''}`);
  console.log(`\n  -- priorBR cap (sigBR floor fixed 0.5) --`);
  for(const pm of [0.4,0.5,0.66,0.8,1.0]) console.log(`   priorBR<=${pm}  ${fmt(gate(0.5,pm))}${pm===0.66?'  <- current':''}`);
  console.log(`\n  -- grid (sigBR x priorBR) WR(n) --`);
  const pms=[0.5,0.66,0.8,1.0]; console.log('    sigBR\\pBR   '+pms.map(p=>('<='+p).padEnd(13)).join(''));
  for(const sm of [0.3,0.4,0.5,0.6]){ let row='    >'+sm+'        '; for(const pm of pms) row+=fmt(gate(sm,pm)).padEnd(13); console.log(row); }
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
