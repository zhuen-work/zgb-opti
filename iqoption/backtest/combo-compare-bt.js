// Which COMBO is best? Compare union WR of several BB/MidBB gate pairings. Shared: K(1.5,2.5]σ, run3.
//   BB qualifies on body-in-range (no start-far). MidBB qualifies on start-far (+ optional body).
//   union = BB-qualify OR MidBB-qualify. Also reports the MidBB-ONLY (non-BB) slice = combo's added value.
// breakeven 53.2%. IS60/OOS40. NOTE: body recompute noisy offline — directional.
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',2083:'AMZN/Ebay',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5;
const BLOCKS = Number(process.env.BLOCKS||16);
// configs: bb=[lo,hi] body for BB; mb=null (no body, start-far only) or [lo,hi] body+start-far
const CFGS = [
  {name:'A CURRENT: BB(0.5,1] + MidBB(none)', bb:[0.5,1.0], mb:null},
  {name:'B BB(1,1.5] + MidBB(none)',          bb:[1.0,1.5], mb:null},
  {name:'C BB(1,1.5] + MidBB(1,2]',           bb:[1.0,1.5], mb:[1.0,2.0]},
  {name:'D BB(0.5,1] + MidBB(1,2]',           bb:[0.5,1.0], mb:[1.0,2.0]},
  {name:'E BB(1,2] + MidBB(none)',            bb:[1.0,2.0], mb:null},
  {name:'F BB(1,1.5] + MidBB(1,1.5] [collapse]', bb:[1.0,1.5], mb:[1.0,1.5]},
];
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
  // collect raw MidBB-superset signals with ratio + startOk
  const sigs=[];
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run!==3)continue;
      const c2=M.get(t-60); const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const ratio=b2>0?b1/b2:(b1>0?99:1);
      const old=M.get(t-(run-1)*60); const startOk = !!(old && (dir==='LOWER'?(old.o>s.mean):(old.o<s.mean)));
      sigs.push({t,win:(dir==='HIGHER')===(nxt.c>cd.c),ratio,startOk});
    }
  }
  const inb=(r,g)=>g&&r>g[0]&&r<=g[1];
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log('\n=== COMBO comparison · 9-asset · '+days+'d · BE 53.2% · MidBB-superset signals='+sigs.length+' ===\n');
  console.log('  config                              UNION WR (n)        IS / OOS       MidBB-only add (n)');
  for(const cfg of CFGS){
    const bbQ = s => inb(s.ratio,cfg.bb);
    const mbQ = s => s.startOk && (cfg.mb===null ? true : inb(s.ratio,cfg.mb));
    const union = sigs.filter(s=>bbQ(s)||mbQ(s));
    const mbOnly = sigs.filter(s=>mbQ(s)&&!bbQ(s));   // combo's genuine added value over BB-alone
    const u=agg(union), mo=agg(mbOnly);
    console.log('  '+cfg.name.padEnd(34)+'  '+pc(u.all).padStart(6)+'±'+ci(u.all)+' ('+String(u.all[1]).padStart(4)+')   '+pc(u.is).padStart(6)+' / '+pc(u.oos).padStart(6)+'   '+pc(mo.all).padStart(6)+' ('+String(mo.all[1]).padStart(3)+')');
  }
  console.log('\n  (UNION = what the bot trades; MidBB-only add = signals MidBB brings that BB would miss — combo only "worth it" if this slice is sizeable AND >= BE)\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
