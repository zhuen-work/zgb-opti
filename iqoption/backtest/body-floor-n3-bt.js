// Body-floor sweep using BODY_N=3 (sig / mean of 2 priors), full cfg (BB, K1.5-2.5, run3, reject-startfar ON, candle ON).
// Does loosening the floor work better on the steadier n=3 metric? Cap held 15. breakeven ~53%.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BMAX=15, SIGBR=0.5, PRIBR=0.66;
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
  const sigs=[];  // {win, r3}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run!==3)continue;
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean))); if(startFar)continue;
      const sbr=BR(cd), pbr=c2?BR(c2):null; if(sbr==null)continue; if(!(sbr>SIGBR && pbr!=null && pbr<=PRIBR))continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3 = m>0 ? sb/m : (sb>0?99:1);
      sigs.push({win:(dir==='HIGHER')===(nxt.c>cd.c), r3});
    }
  }
  const fmt=a=>{const w=a.filter(x=>x.win).length,n=a.length;return n?`${(100*w/n).toFixed(1)}% (${w}/${n})`:'  -  ';};
  const seg=(lo,hi)=>sigs.filter(x=>x.r3>lo&&x.r3<=hi);
  console.log(`\n=== Body-floor sweep · BODY_N=3 · full cfg (BB+reject+candle) · ${days}d · BE ~53% ===\n`);
  console.log('  floor (body(X,15] n3)   WR (n)            /day');
  for(const lo of [1.0,1.5,2.0,2.5,3.0]){ const a=seg(lo,BMAX); const cur=lo===2.0?' <- current floor':'';
    console.log(`   body(${lo},15]        ${fmt(a).padEnd(18)} ${(a.length/(days||1)).toFixed(0)}/day${cur}`); }
  console.log('\n  per-bucket (n3):');
  for(const [lo,hi,l] of [[0.5,1.0,'(.5,1]'],[1.0,1.5,'(1,1.5]'],[1.5,2.0,'(1.5,2]'],[2.0,3.0,'(2,3]'],[3.0,5.0,'(3,5]'],[5.0,15,'(5,15]']]){
    const a=seg(lo,hi); console.log(`   ${l.padEnd(9)} ${fmt(a)}`); }
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
