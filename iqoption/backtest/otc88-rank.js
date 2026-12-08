// Rank the OTC digital universe with payout >=88% (read from the IQ UI Profit list, 2026-06-22).
// Config = live staged: K floor 1.5σ, exhaust 2.5 (reject D>2.5), run exactly 3, body (0.05,1]×n2.
// Robust metric = K+run only (body recompute is noisy). breakeven 53.2%. IS=first60% / OOS=last40%.
// Ranks by K+run ALL WR, requires n>=MINN for a ranked slot; flags IS/OOS consistency.
const { chromium } = require('playwright-core');
const ASSETS = {
  2451:'Anthropic',2452:'OpenAI',2443:'SpaceX',           // 94%
  2434:'USD/VND',2186:'USD/ARS',79:'EUR/JPY',2048:'AUS200',2188:'USD/DOP',1857:'XAUUSD',1941:'ETH/USD',1978:'SOL/USD',2045:'FR40', // 89%
  2431:'USD/SAR',2435:'USD/NGN',2436:'USD/PHP',76:'EUR/USD',2093:'GER30/UK100',2438:'USD/CLP',1859:'USOUSD',2107:'XRP',2299:'USD/COP',2432:'USD/MYR',2298:'USD/BRL',2083:'AMZN/Ebay',1975:'SHIB' // 88%
};
const PAY = {2451:94,2452:94,2443:94,2434:89,2186:89,79:89,2048:89,2188:89,1857:89,1941:89,1978:89,2045:89,2431:88,2435:88,2436:88,76:88,2093:88,2438:88,1859:88,2107:88,2299:88,2432:88,2298:88,2083:88,1975:88};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5;
const MINN = Number(process.env.MINN||120);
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
  const per={};
  for(const id of IDS){ const M=got[id]; per[id]=[]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;
      per[id].push({t,win:(dir==='HIGHER')===(nxt.c>cd.c)});
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const wr=([w,n])=>n?100*w/n:0; const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  const rows=IDS.map(id=>({id,name:ASSETS[id],pay:PAY[id],a:agg(per[id])})).filter(r=>r.a.all[1]>0);
  rows.sort((x,y)=>wr(y.a.all)-wr(x.a.all));
  console.log('\n=== OTC payout>=88% · K(1.5,2.5]σ run3 · '+days+'d · breakeven 53.2% · MINN='+MINN+' ===\n');
  console.log('  #  asset        pay   WR (n)          IS / OOS          consistent?');
  let rank=0;
  for(const r of rows){ const okN=r.a.all[1]>=MINN; if(okN)rank++;
    const both = wr(r.a.is)>=53.2 && wr(r.a.oos)>=53.2;
    const tag = !okN?'  (thin n<'+MINN+')':(both?'  ✅ both>BE':(wr(r.a.all)>=53.2?'  ~ split mixed':'  ❌'));
    console.log('  '+(okN?String(rank).padStart(2):' ·')+'  '+r.name.padEnd(11)+'  '+String(r.pay)+'%  '+pc(r.a.all).padStart(6)+'±'+ci(r.a.all)+' ('+String(r.a.all[1]).padStart(3)+')   '+pc(r.a.is).padStart(6)+' / '+pc(r.a.oos).padStart(6)+tag); }
  const top9 = rows.filter(r=>r.a.all[1]>=MINN).slice(0,9);
  console.log('\n=== TOP 9 (n>='+MINN+', by WR) ===');
  console.log('  '+top9.map(r=>r.name+' '+pc(r.a.all)).join('  ·  '));
  console.log('  IDS='+top9.map(r=>r.id).join(','));
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
