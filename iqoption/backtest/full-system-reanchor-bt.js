// RESEARCH: FULL-SYSTEM equity sim, re-anchor 10min vs 20min. Not recovery-only — this walks the whole bot loop:
//   - take next BB(20,2) breakout across all assets when flat (entry filters: BB_MIN_WIDTH baked into signal list)
//   - L6 martingale ladder (base=UNIT*floor(bal/2.5), MULT, all-in 6th leg, WIPE at streak 6)
//   - seq4 recovery (bet original dir after 3 opposite candles + break-gate on legs>=2); re-anchor to next fresh
//     BB breakout on ANY asset if it stalls past THRESHOLD min
//   - session caps: MAX_WINS=5 banks & ends session; DANGER lock-in ends session when a win clears streak>=4;
//     45-min session cap; on WIPE re-deposit to START balance
// Reports per threshold: net P&L, win rate, #wipes, wipes/1000 base trades, avg recovery min, sessions, final bal.
// Both thresholds see the IDENTICAL entry stream — only recovery handling diverges. 1-min candles → min==candles.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 2434:'USD/VND', 2048:'AUS200', 2439:'USD/BDT' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2; const N=Number(process.env.SEQ4_CANDLES||3);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003);
const THRESHOLDS=(process.env.THRESHOLDS||'10,20').split(',').map(Number);
// L6 ladder
const UNIT=0.029375, MULT=2.1525, MAX_STREAK=6, TIER=2.5, PAYOUT=0.88, START=Number(process.env.START||250);
const MAX_WINS=5, DANGER_AT=4, SESSION_MIN=45;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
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

  const mk=()=>({pnl:0,base:0,recLegs:0,win:0,loss:0,wipes:0,sessions:0,recMin:0,recN:0,reanch:0,bal:START,maxStreakHit:0});
  const acc={}; for(const thr of THRESHOLDS) acc[thr]={IS:mk(),OOS:mk()};

  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const tag=w<ISWINS?'IS':'OOS';
    const A={}; const signals=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],o:e[1].o,c:e[1].c})); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK);
      A[id]={arr,C,O,B};
      for(let i=20;i<C.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        const r=settle(C,i,dir); if(r==null||r==='tie')continue; signals.push({from:arr[i].from,id,idx:i,dir,win:r==='win'}); }
    }
    signals.sort((a,b)=>a.from-b.from);
    const nextSig=(minFrom)=>{ let lo=0,hi=signals.length; while(lo<hi){const m=(lo+hi)>>1; if(signals[m].from<=minFrom)lo=m+1; else hi=m;} return lo<signals.length?lo:-1; };
    const findSeq4=(id,D,startFrom,deadlineFrom,legs)=>{ const a=A[id]; if(!a)return -1; const want=D==='HIGHER'?'RED':'GREEN';
      let i=0; while(i<a.arr.length && a.arr[i].from<=startFrom)i++;
      for(; i<a.arr.length-1 && a.arr[i].from<=deadlineFrom; i++){ if(i<N-1)continue;
        let run=true; for(let k=0;k<N;k++){ if(colAt(a.O,a.C,i-k)!==want){run=false;break;} } if(!run)continue;
        let brk=true; if(legs>=1){ brk = i>=N && colAt(a.O,a.C,i-N)!==want; } if(!brk)continue; return i; }
      return -1; };

    for(const thr of THRESHOLDS){ const ac=acc[thr][tag]; const THRs=thr*60;
      let bal=ac.bal; let sIdx=0; let winCount=0; let sessionStart=null;
      while(sIdx<signals.length){ const sig=signals[sIdx];
        // base entry (flat)
        if(sessionStart==null) sessionStart=sig.from;
        let base=roundCent(UNIT*Math.floor(bal/TIER)); if(base<0.01)base=0.01;
        ac.base++;
        const r0= sig.win?'win':'loss';
        if(r0==='win'){ const p=roundCent(base*PAYOUT); bal+=p; ac.pnl+=p; ac.win++; winCount++;
          // base win ends a "ride"? live presses; here treat each base win as a banked win toward MAX_WINS
          let endSession=(winCount>=MAX_WINS);
          // 45-min cap (flat after a win)
          if(!endSession && (sig.from - sessionStart)/60 >= SESSION_MIN) endSession=true;
          if(endSession){ ac.sessions++; winCount=0; sessionStart=null; }
          sIdx = Math.max(sIdx+1, nextSig(A[sig.id].arr[sig.idx+1]? A[sig.id].arr[sig.idx+1].from : sig.from)); continue;
        }
        // base LOSS → recovery
        bal-=base; ac.pnl-=base; ac.loss++;
        let streak=1, curId=sig.id, curDir=sig.dir, stake=base;
        const arr0=A[sig.id].arr; let scanFrom=arr0[sig.idx+1]?arr0[sig.idx+1].from:sig.from+60; let anchorFrom=scanFrom;
        const from0=sig.from; let wiped=false, recovered=false, guard=0, endFrom=scanFrom;
        while(streak<MAX_STREAK){ if(++guard>3000){break;}
          stake = (streak>=MAX_STREAK-1)? floorCent(bal) : roundCent(stake*MULT); if(stake<0.01)stake=0.01;
          const a=A[curId]; if(!a)break;
          const j=findSeq4(curId,curDir,scanFrom,anchorFrom+THRs,streak-1); // legs done = streak-1
          let entryFrom,res,entryArr=a,entryIdx;
          if(j>=0){ entryIdx=j; res=settle(a.C,j,curDir); entryFrom=a.arr[j].from; ac.recLegs++; }
          else { const ni=nextSig(Math.max(anchorFrom+THRs,scanFrom)); if(ni<0)break; const ns=signals[ni];
            ac.reanch++; curId=ns.id; curDir=ns.dir; anchorFrom=ns.from; entryArr=A[curId]; entryIdx=ns.idx; entryFrom=ns.from; res=ns.win?'win':'loss'; ac.recLegs++; }
          if(res==null)break; if(res==='tie'){ scanFrom=entryArr.arr[Math.min(entryIdx+2,entryArr.arr.length-1)].from; continue; }
          if(res==='win'){ const p=roundCent(stake*PAYOUT); bal+=p; ac.pnl+=p; ac.win++; recovered=true; endFrom=entryFrom;
            ac.recMin+=(entryFrom-from0)/60; ac.recN++;
            // recovery win clearing streak>=DANGER_AT ends session
            winCount++; let endSession=(streak>=DANGER_AT)||(winCount>=MAX_WINS)|| ((entryFrom-sessionStart)/60>=SESSION_MIN);
            if(endSession){ ac.sessions++; winCount=0; sessionStart=null; }
            break;
          } else { bal-=stake; ac.pnl-=stake; ac.loss++; streak++; endFrom=entryFrom;
            scanFrom=entryArr.arr[Math.min(entryIdx+2,entryArr.arr.length-1)].from; if(curId===sig.id) anchorFrom=anchorFrom; // keep window on same asset
            if(streak>=MAX_STREAK){ wiped=true; } }
        }
        if(streak>ac.maxStreakHit)ac.maxStreakHit=streak;
        if(wiped){ ac.wipes++; ac.sessions++; bal=START; winCount=0; sessionStart=null; } // re-deposit
        // advance pointer past the recovery end time
        sIdx = Math.max(sIdx+1, nextSig(endFrom));
      }
      ac.bal=bal;
    }
  }
  const f=x=>x.toFixed(2);
  console.log(`\n=== FULL-SYSTEM re-anchor sweep · L6 · seq4 N=${N} · BB(20,${BBK}) · start $${START} ===`);
  console.log(`(identical entry stream both thresholds; only recovery handling differs. negative-EV system — both bleed.)\n`);
  console.log(`  thr   base-trades  win%      net P&L     #wipes  wipes/1k  avg-rec-min  reanch-legs  sessions  end-bal`);
  for(const thr of THRESHOLDS){ const I=acc[thr].IS,O=acc[thr].OOS; const T={}; for(const k of Object.keys(I)) T[k]=(typeof I[k]==='number'?I[k]+O[k]:0);
    const tt=T.win+T.loss; const wr=tt?100*T.win/tt:0; const w1k=T.base?1000*T.wipes/T.base:0;
    const arm=T.recN?(T.recMin/T.recN):0;
    console.log(`  ${String(thr).padStart(2)}m  ${String(T.base).padStart(9)}    ${f(wr)}%  ${(T.pnl>=0?'+':'')}${f(T.pnl).padStart(9)}   ${String(T.wipes).padStart(5)}    ${f(w1k).padStart(5)}     ${f(arm).padStart(6)}     ${String(T.reanch).padStart(6)}    ${String(T.sessions).padStart(5)}   ${f(I.bal)}/${f(O.bal)}`);
  }
  console.log(`\nIS/OOS net P&L + wipes split:`);
  for(const thr of THRESHOLDS){ const I=acc[thr].IS,O=acc[thr].OOS;
    console.log(`  ${String(thr).padStart(2)}m  IS P&L ${(I.pnl>=0?'+':'')}${f(I.pnl)} (${I.wipes} wipes)  ·  OOS P&L ${(O.pnl>=0?'+':'')}${f(O.pnl)} (${O.wipes} wipes)`); }
  console.log(`\nwin% = all trades incl recovery legs · wipes/1k = full wipes per 1000 base trades · avg-rec-min = mean minutes a recovery took.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
