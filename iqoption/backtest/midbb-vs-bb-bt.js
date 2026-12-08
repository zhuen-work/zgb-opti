// BB vs MidBB head-to-head on the live 9-asset roster. Shared: K(1.5,2.5]σ, run exactly 3.
//   BB    = + body gate (0.5,1]×n2, NO start-far.
//   MidBB = + start-far gate (oldest run candle opens far side of SMA20 mid), NO body.
//   COMBO = either qualifies (prefer MidBB) — for reference.
// breakeven 53.2%. IS60/OOS40. settle M.get(t+60).c vs M.get(t).c.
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
  const bb={}, mb={}, combo={};
  for(const id of IDS){ const M=got[id]; bb[id]=[]; mb[id]=[]; combo[id]=[]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run!==3)continue;
      const rec={t,win:(dir==='HIGHER')===(nxt.c>cd.c)};
      // BB: body gate
      const c2=M.get(t-60); const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const ratio=b2>0?b1/b2:(b1>0?99:1);
      const bodyOk = ratio>BMIN && ratio<=BMAX;
      // MidBB: start-far gate
      const old=M.get(t-(run-1)*60); const startOk = old && (dir==='LOWER'?(old.o>s.mean):(old.o<s.mean));
      if(bodyOk) bb[id].push(rec);
      if(startOk) mb[id].push(rec);
      if(startOk||bodyOk) combo[id].push(rec);   // prefer-MidBB doesn't change WR of the union set
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log('\n=== BB vs MidBB · 9-asset · '+days+'d · BE 53.2% ===\n');
  console.log('  asset        BB WR (n)            MidBB WR (n)         winner');
  let BB=[],MB=[],CO=[];
  for(const id of IDS){ const a=agg(bb[id]), b2=agg(mb[id]); BB=BB.concat(bb[id]); MB=MB.concat(mb[id]); CO=CO.concat(combo[id]);
    const wbb=a.all[1]?100*a.all[0]/a.all[1]:0, wmb=b2.all[1]?100*b2.all[0]/b2.all[1]:0;
    const win = wmb>wbb?'MidBB':wbb>wmb?'BB':'=';
    console.log('  '+ASSETS[id].padEnd(11)+'  '+pc(a.all).padStart(6)+'±'+ci(a.all)+' ('+String(a.all[1]).padStart(3)+')    '+pc(b2.all).padStart(6)+'±'+ci(b2.all)+' ('+String(b2.all[1]).padStart(3)+')    '+win); }
  const GBB=agg(BB), GMB=agg(MB), GCO=agg(CO);
  console.log('\n  BB      IS '+pc(GBB.is)+' ('+GBB.is[1]+')   OOS '+pc(GBB.oos)+' ('+GBB.oos[1]+')   ALL '+pc(GBB.all)+'±'+ci(GBB.all)+' ('+GBB.all[1]+')');
  console.log('  MidBB   IS '+pc(GMB.is)+' ('+GMB.is[1]+')   OOS '+pc(GMB.oos)+' ('+GMB.oos[1]+')   ALL '+pc(GMB.all)+'±'+ci(GMB.all)+' ('+GMB.all[1]+')');
  console.log('  COMBO   IS '+pc(GCO.is)+' ('+GCO.is[1]+')   OOS '+pc(GCO.oos)+' ('+GCO.oos[1]+')   ALL '+pc(GCO.all)+'±'+ci(GCO.all)+' ('+GCO.all[1]+')  [union, ref]\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
