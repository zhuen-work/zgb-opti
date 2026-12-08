// MidBB Breakout (K1.5/2.5, run3, start-far gate) — body ratio ENABLED (0.5,1]×n2 vs DISABLED.
// Question: does layering BB's body gate on top of MidBB's start-far gate help or hurt?
// breakeven 53.2%. IS60/OOS40. settle M.get(t+60).c vs M.get(t).c. 9-asset live roster.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BMIN=0.5, BMAX=1.0;
const BLOCKS = Number(process.env.BLOCKS||16);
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
  await new Promise(r=>setTimeout(r,10000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  let tMin=Infinity,tMax=-Infinity;
  for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400).toFixed(1);
  const noBody={}, withBody={};
  for(const id of IDS){ const M=got[id]; noBody[id]=[]; withBody[id]=[]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run!==3)continue;
      const old=M.get(t-(run-1)*60); if(!old)continue;                     // start-far gate
      const startOk=dir==='LOWER'?(old.o>s.mean):(old.o<s.mean); if(!startOk)continue;
      const rec={t,win:(dir==='HIGHER')===(nxt.c>cd.c)};
      noBody[id].push(rec);                                                // MidBB as-is (no body)
      const c2=M.get(t-60); const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const ratio=b2>0?b1/b2:(b1>0?99:1);
      if(ratio>BMIN&&ratio<=BMAX) withBody[id].push(rec);                  // MidBB + body(0.5,1]
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log('\n=== MidBB · body DISABLED vs ENABLED(0.5,1]×n2 · '+days+'d · BE 53.2% ===\n');
  console.log('  asset        body OFF WR (n)       body ON WR (n)       kept%');
  let NB=[],WB=[];
  for(const id of IDS){ const nb=agg(noBody[id]), wb=agg(withBody[id]); NB=NB.concat(noBody[id]); WB=WB.concat(withBody[id]);
    const kept=nb.all[1]?(100*wb.all[1]/nb.all[1]).toFixed(0):'0';
    console.log('  '+ASSETS[id].padEnd(11)+'  '+pc(nb.all).padStart(6)+'±'+ci(nb.all)+' ('+String(nb.all[1]).padStart(3)+')    '+pc(wb.all).padStart(6)+'±'+ci(wb.all)+' ('+String(wb.all[1]).padStart(3)+')    '+kept+'%'); }
  const GNB=agg(NB), GWB=agg(WB);
  console.log('\n  body OFF   IS '+pc(GNB.is)+' ('+GNB.is[1]+')   OOS '+pc(GNB.oos)+' ('+GNB.oos[1]+')   ALL '+pc(GNB.all)+'±'+ci(GNB.all)+' ('+GNB.all[1]+')');
  console.log('  body ON    IS '+pc(GWB.is)+' ('+GWB.is[1]+')   OOS '+pc(GWB.oos)+' ('+GWB.oos[1]+')   ALL '+pc(GWB.all)+'±'+ci(GWB.all)+' ('+GWB.all[1]+')   kept '+(100*GWB.all[1]/GNB.all[1]).toFixed(0)+'%\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
