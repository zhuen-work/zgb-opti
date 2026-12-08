// Backtest the NEW 9-asset list with the staged config: BB_K=1.5 floor, exhaust 2.5, run 3-3, body>=1.0.
// breakeven 53.2%. settle M.get(t+60).c vs strike M.get(t).c. IS=first 60% / OOS=last 40%. Per-asset + overall.
const { chromium } = require('playwright-core');
const ASSETS = {79:'EUR/JPY',85:'USD/JPY',1857:'XAUUSD',2045:'FR40',2048:'AUS200',2124:'USD/TRY',2188:'USD/DOP',2451:'Anthropic',2452:'OpenAI'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BODY_MIN=1.0;
const BLOCKS = Number(process.env.BLOCKS||10);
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
      await new Promise(r=>setTimeout(r,80)); } }
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  let tMin=Infinity,tMax=-Infinity;
  for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400).toFixed(1);
  const perA={}; const ALL=[];
  for(const id of IDS){ const M=got[id]; perA[id]=[]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),c2=M.get(t-60),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>=K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;
      const b1=Math.abs(cd.c-cd.o),b2=Math.abs(c2.c-c2.o); const ratio=b2>0?b1/b2:(b1>0?99:1);
      if(ratio<BODY_MIN)continue;
      const rec={t,win:(dir==='HIGHER')===(nxt.c>cd.c)}; perA[id].push(rec); ALL.push(rec);
    }
  }
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log('\n=== NEW 9-ASSET LIST · K=1.5 floor, exhaust 2.5, run 3-3, body>=1 · '+days+'d · breakeven 53.2% ===\n');
  console.log('  asset       ALL WR (n)         sig/day');
  for(const id of IDS){ const a=agg(perA[id]); const star=ASSETS[id]==='Anthropic'||id===85||id===2124||id===79?' ← NEW':''; console.log('  '+ASSETS[id].padEnd(10)+' '+pc(a.all).padStart(6)+'±'+ci(a.all)+' ('+String(a.all[1]).padStart(4)+')   '+(a.all[1]/(days||1)).toFixed(1)+star); }
  const A=agg(ALL);
  console.log('\n  OVERALL    IS '+pc(A.is)+' ('+A.is[1]+')   OOS '+pc(A.oos)+' ('+A.oos[1]+')   ALL '+pc(A.all)+'±'+ci(A.all)+' ('+A.all[1]+')   '+(A.all[1]/(days||1)).toFixed(0)+'/day\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
