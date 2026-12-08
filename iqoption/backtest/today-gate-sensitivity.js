// Gate-sensitivity for TODAY: are the K and body gates filtering out good-WR signal volume?
// Population = run-3 same-colour breakouts (the run gate, kept fixed) on the live 9-asset roster, last HOURS h.
// For each candidate: dir = run colour, K = signed σ-distance of close from SMA20 mean (in the run dir), body = signal/prior(n2).
// Reports K-buckets (body unconstrained) and body-buckets (K unconstrained) — WR + n + whether INSIDE the current gate.
// Current gates: K in (1.5,2.5], body in (1,2]. breakeven ~53.2% (88%) / 52.9% (89%).
const { chromium } = require('playwright-core');
const ASSETS = {2436:'USD/PHP',2093:'GER30/UK100',1859:'USOUSD',2048:'AUS200',2188:'USD/DOP',1941:'ETH/USD',2045:'FR40',2432:'USD/MYR',2431:'USD/SAR'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20;
const HOURS = Number(process.env.HOURS||24);          // "today" window = last HOURS hours
const BLOCKS = Number(process.env.BLOCKS||8);
const KF=1.5, KE=2.5, BMIN=1.0, BMAX=2.0;             // current live gates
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
  const nowSec=Math.floor(Date.now()/1000), cutoff=nowSec-HOURS*3600;
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const sigs=[]; let tMin=Infinity,tMax=-Infinity;
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      if(t<cutoff)continue;
      const cd=M.get(t),nxt=M.get(t+60); const s=stats(M,t);
      if(!cd||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const col=colour(cd); if(col==='D')continue;
      const run=runLen(M,t,col); if(run!==3)continue;                 // run-3 fixed (the run gate)
      const dir = col==='G'?'HIGHER':'LOWER';
      const K = (dir==='HIGHER' ? (cd.c-s.mean) : (s.mean-cd.c))/s.sd; // signed σ-dist in the run dir
      const c2=M.get(t-60); const b1=Math.abs(cd.c-cd.o),b2=c2?Math.abs(c2.c-c2.o):0; const ratio=b2>0?b1/b2:(b1>0?99:1);
      sigs.push({t,win:(dir==='HIGHER')===(nxt.c>cd.c),K,ratio});
      if(t<tMin)tMin=t; if(t>tMax)tMax=t;
    }
  }
  const hrs=((tMax-tMin)/3600).toFixed(1);
  const wr=a=>{const w=a.filter(s=>s.win).length,n=a.length;return n?(100*w/n).toFixed(1)+'%':'  -  ';};
  const ci=a=>{const w=a.filter(s=>s.win).length,n=a.length;return n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';};
  const seg=(arr,lo,hi,key)=>arr.filter(s=>s[key]>lo&&s[key]<=hi);
  console.log('\n=== TODAY gate-sensitivity · run-3 breakouts · last '+hrs+'h · '+sigs.length+' candidates · BE ~53.2% ===');
  console.log('current gates: K(1.5,2.5]σ  body(1,2]×n2\n');
  console.log('  ── K-distance (body UNCONSTRAINED) ──   [* = inside current K gate]');
  const kb=[[-9,1.0],[1.0,1.25],[1.25,1.5],[1.5,2.0],[2.0,2.5],[2.5,3.0],[3.0,99]];
  for(const [lo,hi] of kb){ const a=seg(sigs,lo,hi,'K'); const inside=lo>=KF&&hi<=KE?' *':'  ';
    const lbl='('+(lo<=-9?'-∞':lo)+','+(hi>=99?'∞':hi)+']'; console.log('   '+inside+' K'+lbl.padEnd(11)+' '+wr(a).padStart(6)+'±'+ci(a)+' (n='+a.length+')'); }
  console.log('\n  ── body ratio (K UNCONSTRAINED) ──      [* = inside current body gate]');
  const bb=[[0,0.5],[0.5,1.0],[1.0,1.5],[1.5,2.0],[2.0,3.0],[3.0,99]];
  for(const [lo,hi] of bb){ const a=seg(sigs,lo,hi,'ratio'); const inside=lo>=BMIN&&hi<=BMAX?' *':'  ';
    const lbl='('+lo+','+(hi>=99?'∞':hi)+']'; console.log('   '+inside+' body'+lbl.padEnd(9)+' '+wr(a).padStart(6)+'±'+ci(a)+' (n='+a.length+')'); }
  // current full gate vs loosened
  const cur=sigs.filter(s=>s.K>KF&&s.K<=KE&&s.ratio>BMIN&&s.ratio<=BMAX);
  const allRun=sigs;
  const kOnly=sigs.filter(s=>s.K>KF&&s.K<=KE);
  const bOnly=sigs.filter(s=>s.ratio>BMIN&&s.ratio<=BMAX);
  console.log('\n  ── what each gate keeps (of '+sigs.length+' run-3 candidates) ──');
  console.log('   run-3 only (no K/body)   '+wr(allRun).padStart(6)+' (n='+allRun.length+')   '+(allRun.length/(hrs/24||1)).toFixed(0)+'/day');
  console.log('   + K(1.5,2.5] only        '+wr(kOnly).padStart(6)+' (n='+kOnly.length+')');
  console.log('   + body(1,2] only         '+wr(bOnly).padStart(6)+' (n='+bOnly.length+')');
  console.log('   + BOTH (current live)    '+wr(cur).padStart(6)+' (n='+cur.length+')   keeps '+(100*cur.length/(allRun.length||1)).toFixed(0)+'% of candidates');
  const combo=(kl,kh,bl,bh)=>sigs.filter(s=>s.K>kl&&s.K<=kh&&s.ratio>bl&&s.ratio<=bh);
  const show=(lbl,a)=>console.log('   '+lbl.padEnd(24)+wr(a).padStart(6)+' (n='+a.length+')   '+(100*a.length/(allRun.length||1)).toFixed(0)+'% kept');
  console.log('\n  ── loosened combos (would they add good volume?) ──');
  show('K(1.5,2.5] body(1,3]', combo(1.5,2.5,1,3));
  show('K(1,3] body(1,2]',     combo(1,3,1,2));
  show('K(1,3] body(1,3]',     combo(1,3,1,3));
  show('K(1,3] body(1,∞]',     combo(1,3,1,99));
  show('K(1.25,3] body(1,3]',  combo(1.25,3,1,3));
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
