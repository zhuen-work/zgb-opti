// MidBB Breakout (no body, start-far gate): run 3-3 vs 3-4 on the live 9-asset roster.
// cfg: K floor 1.5σ, exhaust 2.5 (reject D>2.5), run in [MIN,MAX], oldest run candle opens far side of SMA20 mid.
// breakeven 53.2%. IS60/OOS40. settle M.get(t+60).c vs M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5;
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
  // evaluate a signal under a run-range [lo,hi]; returns {win} or null
  const evalSig=(M,t,lo,hi)=>{
    const cd=M.get(t),nxt=M.get(t+60); const s=stats(M,t);
    if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)return null;
    const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
    if(!dir||D>K_EXHAUST)return null;
    const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<lo||run>hi)return null;
    const old=M.get(t-(run-1)*60); if(!old)return null;          // start-far gate (oldest run candle)
    const startOk = dir==='LOWER' ? (old.o>s.mean) : (old.o<s.mean);
    if(!startOk)return null;
    return {t,win:(dir==='HIGHER')===(nxt.c>cd.c)};
  };
  const run33={}, run34={};
  for(const id of IDS){ const M=got[id]; run33[id]=[]; run34[id]=[]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const a3=evalSig(M,t,3,3); if(a3)run33[id].push(a3);
      const a4=evalSig(M,t,3,4); if(a4)run34[id].push(a4);
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log('\n=== MidBB (no body, start-far) · run 3-3 vs 3-4 · '+days+'d · BE 53.2% ===\n');
  console.log('  asset        run3-3 WR (n)        run3-4 WR (n)');
  let A3=[],A4=[];
  for(const id of IDS){ const a3=agg(run33[id]), a4=agg(run34[id]); A3=A3.concat(run33[id]); A4=A4.concat(run34[id]);
    console.log('  '+ASSETS[id].padEnd(11)+'  '+pc(a3.all).padStart(6)+'±'+ci(a3.all)+' ('+String(a3.all[1]).padStart(3)+')    '+pc(a4.all).padStart(6)+'±'+ci(a4.all)+' ('+String(a4.all[1]).padStart(3)+')'); }
  const G3=agg(A3), G4=agg(A4);
  console.log('\n  run3-3   IS '+pc(G3.is)+' ('+G3.is[1]+')   OOS '+pc(G3.oos)+' ('+G3.oos[1]+')   ALL '+pc(G3.all)+'±'+ci(G3.all)+' ('+G3.all[1]+')');
  console.log('  run3-4   IS '+pc(G4.is)+' ('+G4.is[1]+')   OOS '+pc(G4.oos)+' ('+G4.oos[1]+')   ALL '+pc(G4.all)+'±'+ci(G4.all)+' ('+G4.all[1]+')');
  console.log('  Δ run4 adds '+(G4.all[1]-G3.all[1])+' signals ('+(100*(G4.all[1]-G3.all[1])/G3.all[1]).toFixed(0)+'% more)\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
