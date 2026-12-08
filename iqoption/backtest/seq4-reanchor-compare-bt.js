// RESEARCH: seq4 re-anchor threshold 10 vs 15 vs 20 min, head-to-head, over full history.
// Models the REAL re-anchor mechanic: seq4 waits for a 3-opposite-candle run (+break gate on legs>=2) on the
// stuck asset; if no signal appears within THRESHOLD minutes, ABANDON it and take the next fresh BB breakout on
// ANY asset (bet WITH that breakout) as the recovery entry, resetting the wait window. Repeat until recovered
// (a leg wins) or wiped (RECLEGS consecutive recovery losses).
// Per threshold reports: recovered% / wiped% / incomplete%, avg minutes-to-recover, re-anchor rate, and the
// crux split — win rate of seq4-gated entries vs re-anchored fresh-breakout entries (if equal, lower threshold
// wins on speed alone; if gated entries win more, the longer threshold is genuinely better).
// 1-min candles → THRESHOLD minutes == THRESHOLD candles. Settles close[i]->close[i+1]. BB(20,2). L6 → RECLEGS=5.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 2434:'USD/VND', 2048:'AUS200', 2439:'USD/BDT' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2; const N=Number(process.env.SEQ4_CANDLES||3);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=Number(process.env.RECLEGS||5);
const THRESHOLDS=(process.env.THRESHOLDS||'10,15,20').split(',').map(Number);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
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
  const settle=(C,k,dir)=>{if(k+1>=C.length)return null;if(C[k+1]===C[k])return 'tie';return((dir==='HIGHER')===(C[k+1]>C[k]))?'win':'loss';};
  const colAt=(O,C,k)=>{const o=O[k],c=C[k];return c>o?'GREEN':c<o?'RED':'DOJI';};

  // mk per-threshold accumulator
  const mk=()=>({rec:0,wip:0,inc:0,minSum:0,minN:0,reanch:0,legs:0, gW:0,gN:0, rW:0,rN:0});
  const acc={}; for(const thr of THRESHOLDS){acc[thr]={IS:mk(),OOS:mk()};}

  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const tag=w<ISWINS?'IS':'OOS';
    // build per-asset arrays + BB + global signal list for THIS window (contiguous-ish feed)
    const A={}; const signals=[]; // signals: {from, id, idx, dir, win}
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],o:e[1].o,c:e[1].c})); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK); const fromIdx=new Map(arr.map((x,i)=>[x.from,i]));
      A[id]={arr,C,O,B,fromIdx};
      for(let i=20;i<C.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        const r=settle(C,i,dir); if(r==null||r==='tie')continue; signals.push({from:arr[i].from,id,idx:i,dir,win:r==='win'}); }
    }
    signals.sort((a,b)=>a.from-b.from);
    const nextSignal=(minFrom)=>{ // first global breakout strictly after minFrom
      let lo=0,hi=signals.length; while(lo<hi){const m=(lo+hi)>>1; if(signals[m].from<=minFrom)lo=m+1; else hi=m;} return lo<signals.length?signals[lo]:null; };

    // find first seq4 signal on asset `id`, dir D, scanning candles with from in (startFrom, deadlineFrom]
    const findSeq4=(id,D,startFrom,deadlineFrom,legs)=>{ const a=A[id]; if(!a)return null; const want=D==='HIGHER'?'RED':'GREEN';
      // start index = first candle with from>startFrom
      let i=0; while(i<a.arr.length && a.arr[i].from<=startFrom)i++;
      for(; i<a.arr.length-1 && a.arr[i].from<=deadlineFrom; i++){ if(i<N-1)continue;
        let run=true; for(let k=0;k<N;k++){ if(colAt(a.O,a.C,i-k)!==want){run=false;break;} } if(!run)continue;
        let brk=true; if(legs>=1){ brk = i>=N && colAt(a.O,a.C,i-N)!==want; } if(!brk)continue;
        return i; }
      return null; };

    // simulate one recovery sequence for a losing base signal, at threshold thr (minutes==candles*60s)
    const simulate=(baseSig,thr,a_acc)=>{ const THRs=thr*60;
      let curId=baseSig.id, curDir=baseSig.dir, legs=0; const from0=baseSig.from;
      // recovery scanning starts just after the base loss settles (idx+1 candle)
      const arr0=A[baseSig.id].arr; let scanFrom = (baseSig.idx+1<arr0.length)? arr0[baseSig.idx+1].from : baseSig.from+60;
      let anchorFrom = scanFrom; let guard=0;
      while(legs<RECLEGS){ if(++guard>2000){a_acc.inc++;return;}
        const a=A[curId]; if(!a){a_acc.inc++;return;}
        const j=findSeq4(curId,curDir,scanFrom,anchorFrom+THRs,legs);
        if(j!=null){ const r=settle(a.C,j,curDir); if(r==null){a_acc.inc++;return;} if(r==='tie'){ scanFrom=a.arr[Math.min(j+2,a.arr.length-1)].from; continue; }
          legs++; a_acc.gN++; if(r==='win'){a_acc.gW++; a_acc.rec++; a_acc.minSum+=(a.arr[j].from-from0)/60; a_acc.minN++; a_acc.legs+=legs; return;}
          scanFrom=a.arr[Math.min(j+2,a.arr.length-1)].from; continue; }
        // re-anchor: next fresh breakout after the deadline (and not before scanFrom)
        const sig=nextSignal(Math.max(anchorFrom+THRs,scanFrom)); if(!sig){a_acc.inc++;return;}
        a_acc.reanch++; curId=sig.id; curDir=sig.dir; anchorFrom=sig.from; const aN=A[curId];
        legs++; a_acc.rN++; if(sig.win){a_acc.rW++; a_acc.rec++; a_acc.minSum+=(sig.from-from0)/60; a_acc.minN++; a_acc.legs+=legs; return;}
        scanFrom = (sig.idx+1<aN.arr.length)? aN.arr[sig.idx+1].from : sig.from+60;
      }
      a_acc.wip++; // RECLEGS consecutive recovery losses
    };

    for(const baseSig of signals){ if(baseSig.win)continue; // only base LOSSES open a recovery
      for(const thr of THRESHOLDS) simulate(baseSig,thr,acc[thr][tag]); }
  }

  const pct=(x,t)=>t?(x/t*100).toFixed(2):'--';
  console.log(`\n=== seq4 RE-ANCHOR threshold sweep · N=${N} · L6/${RECLEGS} legs · BB(20,${BBK}) ===`);
  console.log(`(per base loss: recovered = a leg won; wiped = ${RECLEGS} straight recovery losses; inc = ran out of data)\n`);
  console.log(`  thr    losses   recovered%        wiped%          avg-min   reanch%   gated-WR        reanchor-WR`);
  for(const thr of THRESHOLDS){ const I=acc[thr].IS,O=acc[thr].OOS;
    const A2={}; for(const k of Object.keys(I)) A2[k]=I[k]+O[k];
    const tot=A2.rec+A2.wip+A2.inc; const avgmin=A2.minN?(A2.minSum/A2.minN).toFixed(1):'--';
    const reanchPct = A2.gN+A2.rN? (100*A2.rN/(A2.gN+A2.rN)).toFixed(1):'--';
    console.log(`  ${String(thr).padStart(2)}m  ${String(tot).padStart(6)}   ${pct(A2.rec,tot)}%±${ci(A2.rec,tot).toFixed(2)}   ${pct(A2.wip,tot)}%±${ci(A2.wip,tot).toFixed(2)}    ${String(avgmin).padStart(5)}    ${String(reanchPct).padStart(5)}%   ${pct(A2.gW,A2.gN)}% (${String(A2.gN).padStart(5)})   ${pct(A2.rW,A2.rN)}% (${String(A2.rN).padStart(5)})`);
  }
  console.log(`\nIS/OOS wiped% split (consistency check):`);
  for(const thr of THRESHOLDS){ const I=acc[thr].IS,O=acc[thr].OOS; const ti=I.rec+I.wip+I.inc, to=O.rec+O.wip+O.inc;
    console.log(`  ${String(thr).padStart(2)}m  IS wiped ${pct(I.wip,ti)}% (${ti})  ·  OOS wiped ${pct(O.wip,to)}% (${to})`); }
  console.log(`\ngated-WR = win rate of seq4 same-asset entries · reanchor-WR = win rate of fresh re-anchored entries.`);
  console.log(`If these two are ~equal, threshold is EV-neutral → pick lowest (10m) for speed. If gated-WR >> reanchor-WR, prefer longer threshold.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
