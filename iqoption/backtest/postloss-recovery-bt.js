// POST-LOSS RECOVERY study: reproduce the strategy's LOSSES from candles, then measure what the SAME asset does
// in the next few candles — to design a same-asset recovery better than seq0 (wait for a fresh signal elsewhere).
// Current cfg reproduced: BB K(1.5,2.5], run 3-4, body(1,inf] n3, candle sigBR>0.5/priorBR<=0.8, reject-start-far. BE ~53.2%.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=2.5, BMIN=1, BMAX=0, RUNLO=3, RUNHI=4, SIGBR=0.5, PRIBR=0.8;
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
  // reproduce entries; collect LOSSES with their asset map + entry time + dir
  const losses=[];  // {M, t, dir}  (t = signal candle; settles t->t+60; loss = nxt against dir)
  let entries=0, wins=0;
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const cd=M.get(t),nxt=M.get(t+60),c2=M.get(t-60),c3=M.get(t-120); const s=stats(M,t);
      if(!cd||!nxt||!c2||!c3||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean+FLOOR*s.sd?'HIGHER':cd.c<s.mean-FLOOR*s.sd?'LOWER':null;
      if(!dir||D>K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; const run=runLen(M,t,want); if(run<RUNLO||(RUNHI>0&&run>RUNHI))continue;
      const sb=bodyOf(cd), m=(bodyOf(c2)+bodyOf(c3))/2; const r3=m>0?sb/m:(sb>0?99:1); if(!(r3>BMIN && (BMAX<=0||r3<=BMAX)))continue;
      const sbr=BR(cd), pbr=c2?BR(c2):null; if(sbr==null||sbr<=SIGBR||pbr==null||pbr>PRIBR)continue;
      const old=M.get(t-(run-1)*60); const startFar=!!(old&&(dir==='LOWER'?(old.o>s.mean):(old.o<s.mean))); if(startFar)continue;
      entries++;
      const win=(dir==='HIGHER')===(nxt.c>cd.c);
      if(win){wins++; continue;}
      losses.push({M,t,dir});
    }
  }
  // recovery analysis: re-enter the SAME asset. L = t+60 = loss-confirm candle.
  // For entry-candle offset j (place on candle L+j*60, settle ->+60), test continuation(same dir) vs reversal(opp).
  const dirWin=(M,m,Dr)=>{const a=M.get(m),nb=M.get(m+60); if(!a||!nb||nb.c===a.c)return null; return (Dr==='HIGHER')===(nb.c>a.c);};
  const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
  const tally={};  // label -> {w,n}
  const add=(lab,res)=>{ if(res==null)return; (tally[lab]=tally[lab]||{w:0,n:0}); tally[lab].n++; if(res)tally[lab].w++; };
  // fade-continue: from L, scan forward up to 4 candles for the FIRST candle opposite to dir (a pullback against our dir),
  //   then re-enter SAME dir on the NEXT candle (seq1 idea). fade-reverse: re-enter OPP after 1 same-as-loss-move candle.
  for(const L of losses){ const M=L.M, t=L.t, dir=L.dir, base=t+60;
    for(let j=0;j<=3;j++){ add(`cont j+${j}`, dirWin(M, base+j*60, dir)); add(`rev  j+${j}`, dirWin(M, base+j*60, opp(dir))); }
    // wait-for-1-fade then continue: fade = candle coloured opposite to dir (HIGHER->expect green for us, fade=red)
    const fadeCol = dir==='HIGHER'?'R':'G';
    let fi=-1; for(let k=0;k<4;k++){ const c=M.get(base+k*60); if(c&&colour(c)===fadeCol){fi=base+k*60;break;} }
    if(fi>=0){ add('fade1->cont', dirWin(M, fi+60, dir)); add('fade1->rev', dirWin(M, fi+60, opp(dir))); }
    // post-loss drift: did price (close) continue the move that beat us (i.e., further against dir) over next 1-3 candles?
    const cL=M.get(base); for(const h of [1,2,3]){ const ch=M.get(base+h*60); if(cL&&ch){ const further = dir==='HIGHER'? (ch.c<cL.c) : (ch.c>cL.c); add(`drift +${h} continues-against`, further); } }
  }
  const fmt=o=>o&&o.n?`${(100*o.w/o.n).toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  console.log(`\n=== POST-LOSS RECOVERY · ${days.toFixed(1)}d · ${entries} entries, ${wins} wins (${(100*wins/entries).toFixed(1)}% base), ${losses.length} losses ===`);
  console.log(`BE ~53.2%. Recovery re-enters the SAME asset. cont=same dir as the losing bet · rev=opposite.\n`);
  console.log('-- immediate / delayed re-entry (j = candles after the loss settles) --');
  for(let j=0;j<=3;j++) console.log(`  j+${j}:  cont ${fmt(tally[`cont j+${j}`])}    rev ${fmt(tally[`rev  j+${j}`])}`);
  console.log('\n-- wait for 1 fade candle, then re-enter (seq1-style) --');
  console.log(`  fade1->cont ${fmt(tally['fade1->cont'])}    fade1->rev ${fmt(tally['fade1->rev'])}`);
  console.log('\n-- post-loss drift: does the move that beat us CONTINUE? (reversal-recovery edge if high) --');
  for(const h of [1,2,3]) console.log(`  +${h} candle continues against our dir: ${fmt(tally[`drift +${h} continues-against`])}`);
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
