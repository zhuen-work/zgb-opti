// RESEARCH: FULL-SYSTEM equity sim comparing ALL recovery modes seq0/seq1/seq2/seq3/seq4 (final spec 2026-06-18).
//   seq0 = off: each recovery leg rides the next fresh BB breakout (any asset, bet WITH it).
//   seq1 = N2 continuation · seq2 = N2 reversal · seq3 = N3 continuation · seq4 = N3 reversal.
//   seq1-4 mechanic: on a loss (orig dir D), wait for nCand candles OPPOSITE to D (the pullback) on the same asset,
//     break-gate on legs>=2; then bet SAME dir (continuation) or OPPOSITE dir (reversal). Re-anchor to a fresh BB
//     signal only after the 20m stall (bet with that breakout).
// Same entry stream (BB20,2 + run3-4 + expand) for every mode; only recovery differs. L6 ladder, wipe@streak6,
// session caps, re-deposit on wipe. Reports net P&L, win%, wipes/1k, avg-rec-min, IS/OOS. 1-min candles.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 1978:'SOL/USD', 2434:'USD/VND', 2093:'GER30/UK100' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RUN_MIN=Number(process.env.BB_RUN_MIN||3), RUN_MAX=Number(process.env.BB_RUN_MAX||4);
const THR=Number(process.env.REANCHOR_MIN||20); const TODAY=process.env.TODAY==='1';
const MODES={ seq0:{off:true}, seq1:{nCand:2,rev:false}, seq2:{nCand:2,rev:true}, seq3:{nCand:3,rev:false}, seq4:{nCand:3,rev:true} };
const UNIT=0.029375, MULT=2.1525, MAX_STREAK=6, TIER=2.5, PAYOUT=0.88, START=Number(process.env.START||250);
const MAX_WINS=5, DANGER_AT=4, SESSION_MIN=45;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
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
  const mk=()=>({pnl:0,base:0,win:0,loss:0,wipes:0,recMin:0,recN:0,reanch:0,bal:START});
  const acc={}; for(const m in MODES) acc[m]={IS:mk(),OOS:mk()};
  const nowMs=Date.now(); const todayStart=Math.floor((Math.floor((nowMs+8*3600*1000)/86400000)*86400000-8*3600*1000)/1000); let totSig=0;

  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const tag=w<ISWINS?'IS':'OOS';
    const A={}; const signals=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],o:e[1].o,c:e[1].c})); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK); A[id]={arr,C,O,B};
      for(let i=20;i<C.length-1;i++){ if(TODAY&&arr[i].from<todayStart)continue; if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue;
        let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        const r=settle(C,i,dir); if(r==null||r==='tie')continue;
        if(RUN_MIN>0){ const wantc=dir==='HIGHER'?'GREEN':'RED'; let run=0; for(let k=0;i-k>=0;k++){if(colAt(O,C,i-k)===wantc)run++;else break;} if(run<RUN_MIN||run>RUN_MAX)continue; }
        signals.push({from:arr[i].from,id,idx:i,dir,win:r==='win'}); }
    }
    signals.sort((a,b)=>a.from-b.from); totSig+=signals.length;
    const nextSig=(minFrom)=>{ let lo=0,hi=signals.length; while(lo<hi){const m=(lo+hi)>>1; if(signals[m].from<=minFrom)lo=m+1; else hi=m;} return lo<signals.length?lo:-1; };
    // find nCand consecutive `want`-colour candles on asset id within (startFrom, deadlineFrom], break-gate on legs>=1
    const findRun=(id,want,nCand,startFrom,deadlineFrom,legs)=>{ const a=A[id]; if(!a)return -1;
      let i=0; while(i<a.arr.length && a.arr[i].from<=startFrom)i++;
      for(; i<a.arr.length-1 && a.arr[i].from<=deadlineFrom; i++){ if(i<nCand-1)continue;
        let run=true; for(let k=0;k<nCand;k++){ if(colAt(a.O,a.C,i-k)!==want){run=false;break;} } if(!run)continue;
        let brk=true; if(legs>=1){ brk = i>=nCand && colAt(a.O,a.C,i-nCand)!==want; } if(!brk)continue; return i; }
      return -1; };

    for(const mname in MODES){ const cfg=MODES[mname]; const ac=acc[mname][tag]; const THRs=THR*60;
      let bal=ac.bal; let sIdx=0; let winCount=0; let sessionStart=null;
      while(sIdx<signals.length){ const sig=signals[sIdx];
        if(sessionStart==null) sessionStart=sig.from;
        let base=roundCent(UNIT*Math.floor(bal/TIER)); if(base<0.01)base=0.01; ac.base++;
        if(sig.win){ const p=roundCent(base*PAYOUT); bal+=p; ac.pnl+=p; ac.win++; winCount++;
          let endS=(winCount>=MAX_WINS)||((sig.from-sessionStart)/60>=SESSION_MIN); if(endS){winCount=0;sessionStart=null;}
          sIdx=Math.max(sIdx+1, nextSig(A[sig.id].arr[sig.idx+1]?A[sig.id].arr[sig.idx+1].from:sig.from)); continue; }
        // base LOSS → recovery
        bal-=base; ac.pnl-=base; ac.loss++;
        let streak=1, curId=sig.id, curD=sig.dir, stake=base;
        const arr0=A[sig.id].arr; let scanFrom=arr0[sig.idx+1]?arr0[sig.idx+1].from:sig.from+60; let anchorFrom=scanFrom;
        const from0=sig.from; let wiped=false, guard=0, endFrom=scanFrom;
        while(streak<MAX_STREAK){ if(++guard>3000)break;
          stake=(streak>=MAX_STREAK-1)?floorCent(bal):roundCent(stake*MULT); if(stake<0.01)stake=0.01;
          let entryArr,entryIdx,entryFrom,res;
          if(cfg.off){ // seq0: ride next fresh signal
            const ni=nextSig(scanFrom-1>from0?scanFrom-1:from0); if(ni<0)break; const ns=signals[ni];
            ac.reanch++; curId=ns.id; entryArr=A[curId]; entryIdx=ns.idx; entryFrom=ns.from; res=ns.win?'win':'loss';
          } else {
            const want = curD==='HIGHER'?'RED':'GREEN';   // candles opposite to current dir (the pullback)
            const betDir = cfg.rev ? opp(curD) : curD;
            const j=findRun(curId,want,cfg.nCand,scanFrom,anchorFrom+THRs,streak-1);
            if(j>=0){ entryArr=A[curId]; entryIdx=j; entryFrom=A[curId].arr[j].from; res=settle(A[curId].C,j,betDir); }
            else { const ni=nextSig(anchorFrom+THRs); if(ni<0)break; const ns=signals[ni];
              ac.reanch++; curId=ns.id; curD=ns.dir; anchorFrom=ns.from; entryArr=A[curId]; entryIdx=ns.idx; entryFrom=ns.from; res=ns.win?'win':'loss'; }
          }
          if(res==null)break; if(res==='tie'){ scanFrom=entryArr.arr[Math.min(entryIdx+2,entryArr.arr.length-1)].from; continue; }
          if(res==='win'){ const p=roundCent(stake*PAYOUT); bal+=p; ac.pnl+=p; ac.win++; endFrom=entryFrom; ac.recMin+=(entryFrom-from0)/60; ac.recN++;
            winCount++; let endS=(streak>=DANGER_AT)||(winCount>=MAX_WINS)||((entryFrom-sessionStart)/60>=SESSION_MIN); if(endS){winCount=0;sessionStart=null;} break; }
          else { bal-=stake; ac.pnl-=stake; ac.loss++; streak++; endFrom=entryFrom; scanFrom=entryArr.arr[Math.min(entryIdx+2,entryArr.arr.length-1)].from; if(streak>=MAX_STREAK)wiped=true; }
        }
        if(wiped){ ac.wipes++; bal=START; winCount=0; sessionStart=null; }
        sIdx=Math.max(sIdx+1, nextSig(endFrom));
      }
      ac.bal=bal;
    }
  }
  const f=x=>x.toFixed(2);
  console.log(`\n=== ALL recovery modes seq0-seq4 · ${TODAY?'TODAY only':'full history'} · L6 · reanchor ${THR}m · run ${RUN_MIN}-${RUN_MAX} · ${totSig} signals · start $${START} ===`);
  console.log(`(identical entry stream; only recovery differs. seq1=N2cont seq2=N2rev seq3=N3cont seq4=N3rev seq0=off)\n`);
  console.log(`  mode   win%      net P&L     #wipes  wipes/1k  avg-rec-min`);
  for(const m of ['seq0','seq1','seq2','seq3','seq4']){ const I=acc[m].IS,O=acc[m].OOS; const T={}; for(const k of Object.keys(I)) T[k]=I[k]+O[k];
    const tt=T.win+T.loss; const wr=tt?100*T.win/tt:0; const w1k=T.base?1000*T.wipes/T.base:0; const arm=T.recN?T.recMin/T.recN:0;
    console.log(`  ${m}   ${f(wr)}%  ${(T.pnl>=0?'+':'')}${f(T.pnl).padStart(9)}   ${String(T.wipes).padStart(5)}    ${f(w1k).padStart(5)}     ${f(arm).padStart(6)}`);
  }
  if(!TODAY){ console.log(`\nIS/OOS net P&L + wipes:`); for(const m of ['seq0','seq1','seq2','seq3','seq4']){ const I=acc[m].IS,O=acc[m].OOS;
    console.log(`  ${m}  IS ${(I.pnl>=0?'+':'')}${f(I.pnl)} (${I.wipes}w) · OOS ${(O.pnl>=0?'+':'')}${f(O.pnl)} (${O.wipes}w)`); } }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
