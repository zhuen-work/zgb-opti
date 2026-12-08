// BACKFILL: momentum-run filter (run 3-4) vs no filter, over TODAY's candles only. BB(20,2) breakout entries.
// Filter: enter only when consecutive same-dir candles ending at the breakout candle (GREEN for HIGHER, RED for
// LOWER) number BB_RUN_MIN..BB_RUN_MAX. Compares entry win-rate of: baseline(all) vs mom-filter(3-4) vs the dropped
// buckets (run<MIN too-young, run>MAX overextended) — so you can see if requiring the run actually improves quality.
// Settles close[i]->close[i+1]. Today = candles with `from` >= 00:00 MYT today.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 1978:'SOL/USD', 2452:'OpenAI', 76:'EUR/USD' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2;
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RUN_MIN=Number(process.env.BB_RUN_MIN||3), RUN_MAX=Number(process.env.BB_RUN_MAX||4);
const N=20;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n,k){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='r'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  // today 00:00 MYT (UTC+8) in epoch seconds
  const nowMs=Date.now(); const mytMid=Math.floor((nowMs+8*3600*1000)/86400000)*86400000 - 8*3600*1000; const todayStart=Math.floor(mytMid/1000);
  const win=await grab(0);
  const mk=()=>({w:0,n:0});
  const acc={all:mk(),mom:mk(),young:mk(),over:mk()};
  const perAssetMom={}, perAssetAll={};
  let totCandlesToday=0;
  for(const id of IDS){ const arrAll=[...win[id].entries()].sort((a,b)=>a[0]-b[0]);
    const arr=arrAll.filter(e=>e[0]>=todayStart).map(e=>({from:e[0],o:e[1].o,c:e[1].c}));
    totCandlesToday+=arr.length;
    console.error(`  [diag] ${ASSETS[id].padEnd(9)} fetched ${arrAll.length} total, ${arr.length} today` + (arrAll.length?` (latest ${new Date(arrAll[arrAll.length-1][0]*1000+8*3600000).toISOString().slice(11,16)} MYT)`:''));
    // use full series for BB context but only COUNT entries whose candle is today
    const full=arrAll.map(e=>({from:e[0],o:e[1].o,c:e[1].c})); const C=full.map(x=>x.c), O=full.map(x=>x.o); const B=bb(C,N,BBK);
    perAssetAll[id]=mk(); perAssetMom[id]=mk();
    for(let i=N;i<C.length-1;i++){ if(full[i].from<todayStart)continue; if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue;
      let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
      const ce=C[i],cs=C[i+1]; if(cs===ce)continue; const won=(dir==='HIGHER')===(cs>ce);
      // run length: consecutive same-dir candles ending at i (incl i)
      const want=dir==='HIGHER'?'GREEN':'RED'; let run=0;
      for(let k=0;i-k>=0;k++){ const o=O[i-k],c=C[i-k]; const col=c>o?'GREEN':c<o?'RED':'DOJI'; if(col===want)run++; else break; }
      acc.all.n++; if(won)acc.all.w++; perAssetAll[id].n++; if(won)perAssetAll[id].w++;
      if(run>=RUN_MIN&&run<=RUN_MAX){ acc.mom.n++; if(won)acc.mom.w++; perAssetMom[id].n++; if(won)perAssetMom[id].w++; }
      else if(run<RUN_MIN){ acc.young.n++; if(won)acc.young.w++; }
      else { acc.over.n++; if(won)acc.over.w++; }
    }
  }
  const pc=(A)=>A.n?(100*A.w/A.n).toFixed(1):'--';
  const d=new Date(todayStart*1000+8*3600*1000);
  console.log(`\n=== MOM-FILTER (run ${RUN_MIN}-${RUN_MAX}) vs NO-FILTER · TODAY only (from ${d.toISOString().slice(0,10)} 00:00 MYT) · BB(20,${BBK}) ===`);
  console.log(`(${totCandlesToday} candles today across ${IDS.length} assets; breakeven 53.2%)\n`);
  console.log(`  bucket                         entries   wins   win%        Δ vs all`);
  const baseWR=acc.all.n?100*acc.all.w/acc.all.n:0;
  for(const [lab,A] of [['NO filter (all breakouts)',acc.all],['MOM filter (run '+RUN_MIN+'-'+RUN_MAX+') = KEPT',acc.mom],['  dropped: run<'+RUN_MIN+' (too young)',acc.young],['  dropped: run>'+RUN_MAX+' (overextended)',acc.over]]){
    const wr=A.n?100*A.w/A.n:0; const dd=wr-baseWR;
    console.log(`  ${lab.padEnd(30)} ${String(A.n).padStart(5)}   ${String(A.w).padStart(4)}   ${pc(A).padStart(5)}%±${ci(A.w,A.n).toFixed(1)}   ${A.n&&lab.startsWith('NO')?'':((dd>=0?'+':'')+dd.toFixed(1)+'pp')}`);
  }
  const keptPct=acc.all.n?(100*acc.mom.n/acc.all.n).toFixed(0):'0';
  console.log(`\nmom filter keeps ${keptPct}% of today's breakouts (${acc.mom.n}/${acc.all.n}).`);
  console.log(`\n  --- per asset (mom-filter WR / all WR · kept n) ---`);
  for(const id of IDS){ const a=perAssetAll[id],m=perAssetMom[id]; if(a.n<3)continue;
    console.log(`  ${ASSETS[id].padEnd(9)} mom ${m.n?(100*m.w/m.n).toFixed(0):'--'}% (${m.n})  ·  all ${(100*a.w/a.n).toFixed(0)}% (${a.n})`); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
