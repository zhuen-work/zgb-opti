// RESEARCH: ORIGINAL seq4 vs NEW seq4 (same-asset-once), full-system equity sim, fixed re-anchor 20m.
//   ORIGINAL: every recovery leg retries the SAME asset via seq4 (3-opposite-run + break-gate on legs>=2);
//             re-anchor to a fresh BB signal only after the 20m stall.
//   ONCE:     leg 1 tries the same asset (seq4, 20m stall→re-anchor); after it loses (streak>=2) STOP retrying
//             the same asset — re-anchor immediately to the next fresh BB signal each subsequent leg.
// Same walk as full-system-reanchor-bt: BB(20,2) entries + L6 ladder + wipe-at-streak-6 + session caps + re-deposit.
// Both modes see the identical entry stream; only recovery handling differs. Reports net P&L, win%, wipes, wipes/1k,
// avg recovery min, re-anchor legs, IS/OOS. 1-min candles. (No mom-run entry filter here — isolates the recovery change.)
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1941:'ETH/USD', 2045:'FR40', 2186:'USD/ARS', 2188:'USD/DOP', 2434:'USD/VND', 2048:'AUS200', 2439:'USD/BDT' };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2; const N=Number(process.env.SEQ4_CANDLES||3);
const TODAY=process.env.TODAY==='1';
const OFFSETS=TODAY?[0]:(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=TODAY?1:Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const THR=Number(process.env.REANCHOR_MIN||20);
const MODES=['original','once'];
const UNIT=0.029375, MULT=2.1525, MAX_STREAK=6, TIER=2.5, PAYOUT=0.88, START=Number(process.env.START||250);
const MAX_WINS=5, DANGER_AT=4, SESSION_MIN=45;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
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
  const mk=()=>({pnl:0,base:0,recLegs:0,win:0,loss:0,wipes:0,sessions:0,recMin:0,recN:0,reanch:0,bal:START});
  const acc={}; for(const m of MODES) acc[m]={IS:mk(),OOS:mk()};

  const nowMs=Date.now(); const todayStart=Math.floor((Math.floor((nowMs+8*3600*1000)/86400000)*86400000 - 8*3600*1000)/1000);
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const tag=w<ISWINS?'IS':'OOS';
    const A={}; const signals=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],o:e[1].o,c:e[1].c})); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK); A[id]={arr,C,O,B};  // BB on FULL series for context
      for(let i=20;i<C.length-1;i++){ if(TODAY && arr[i].from<todayStart)continue;  // TODAY: only generate signals for today's candles (history kept for BB + findSeq4)
        if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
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

    const THRs=THR*60;
    const simulate=(mode,bal,getSig,advance)=>{ /* placeholder */ };

    for(const mode of MODES){ const ac=acc[mode][tag]; let bal=ac.bal; let sIdx=0; let winCount=0; let sessionStart=null;
      while(sIdx<signals.length){ const sig=signals[sIdx];
        if(sessionStart==null) sessionStart=sig.from;
        let base=roundCent(UNIT*Math.floor(bal/TIER)); if(base<0.01)base=0.01; ac.base++;
        if(sig.win){ const p=roundCent(base*PAYOUT); bal+=p; ac.pnl+=p; ac.win++; winCount++;
          let endSession=(winCount>=MAX_WINS)||((sig.from-sessionStart)/60>=SESSION_MIN);
          if(endSession){ ac.sessions++; winCount=0; sessionStart=null; }
          sIdx=Math.max(sIdx+1, nextSig(A[sig.id].arr[sig.idx+1]?A[sig.id].arr[sig.idx+1].from:sig.from)); continue; }
        // base LOSS → recovery
        bal-=base; ac.pnl-=base; ac.loss++;
        let streak=1, curId=sig.id, curDir=sig.dir, stake=base;
        const arr0=A[sig.id].arr; let scanFrom=arr0[sig.idx+1]?arr0[sig.idx+1].from:sig.from+60; let anchorFrom=scanFrom;
        const from0=sig.from; let wiped=false, guard=0, endFrom=scanFrom;
        while(streak<MAX_STREAK){ if(++guard>3000)break;
          stake=(streak>=MAX_STREAK-1)?floorCent(bal):roundCent(stake*MULT); if(stake<0.01)stake=0.01;
          const a=A[curId]; if(!a)break;
          const forceReanchor=(mode==='once' && streak>=2);   // same-asset-once: legs 2+ always re-anchor
          let entryArr,entryIdx,entryFrom,res;
          let j=-1; if(!forceReanchor) j=findSeq4(curId,curDir,scanFrom,anchorFrom+THRs,streak-1);
          if(j>=0){ entryArr=a; entryIdx=j; entryFrom=a.arr[j].from; res=settle(a.C,j,curDir); ac.recLegs++; }
          else { // re-anchor: forced(now) → next fresh after scanFrom ; original stall → next fresh after deadline
            const minFrom = forceReanchor ? scanFrom-1 : (anchorFrom+THRs);
            const ni=nextSig(minFrom); if(ni<0)break; const ns=signals[ni];
            ac.reanch++; curId=ns.id; curDir=ns.dir; anchorFrom=ns.from; entryArr=A[curId]; entryIdx=ns.idx; entryFrom=ns.from; res=ns.win?'win':'loss'; ac.recLegs++; }
          if(res==null)break; if(res==='tie'){ scanFrom=entryArr.arr[Math.min(entryIdx+2,entryArr.arr.length-1)].from; continue; }
          if(res==='win'){ const p=roundCent(stake*PAYOUT); bal+=p; ac.pnl+=p; ac.win++; endFrom=entryFrom; ac.recMin+=(entryFrom-from0)/60; ac.recN++;
            winCount++; let endSession=(streak>=DANGER_AT)||(winCount>=MAX_WINS)||((entryFrom-sessionStart)/60>=SESSION_MIN);
            if(endSession){ ac.sessions++; winCount=0; sessionStart=null; } break; }
          else { bal-=stake; ac.pnl-=stake; ac.loss++; streak++; endFrom=entryFrom; scanFrom=entryArr.arr[Math.min(entryIdx+2,entryArr.arr.length-1)].from; if(streak>=MAX_STREAK)wiped=true; }
        }
        if(wiped){ ac.wipes++; ac.sessions++; bal=START; winCount=0; sessionStart=null; }
        sIdx=Math.max(sIdx+1, nextSig(endFrom));
      }
      ac.bal=bal;
    }
  }
  const f=x=>x.toFixed(2);
  console.log(`\n=== ORIGINAL seq4 vs SAME-ASSET-ONCE · L6 · reanchor ${THR}m · BB(20,${BBK}) · start $${START} ===`);
  console.log(`(identical entry stream; only recovery handling differs)\n`);
  console.log(`  mode       base-trades  win%      net P&L     #wipes  wipes/1k  avg-rec-min  reanch-legs  sessions`);
  for(const mode of MODES){ const I=acc[mode].IS,O=acc[mode].OOS; const T={}; for(const k of Object.keys(I)) T[k]=I[k]+O[k];
    const tt=T.win+T.loss; const wr=tt?100*T.win/tt:0; const w1k=T.base?1000*T.wipes/T.base:0; const arm=T.recN?T.recMin/T.recN:0;
    console.log(`  ${mode.padEnd(9)}  ${String(T.base).padStart(9)}    ${f(wr)}%  ${(T.pnl>=0?'+':'')}${f(T.pnl).padStart(9)}   ${String(T.wipes).padStart(5)}    ${f(w1k).padStart(5)}     ${f(arm).padStart(6)}     ${String(T.reanch).padStart(6)}    ${String(T.sessions).padStart(5)}`);
  }
  console.log(`\nIS/OOS P&L + wipes:`);
  for(const mode of MODES){ const I=acc[mode].IS,O=acc[mode].OOS;
    console.log(`  ${mode.padEnd(9)}  IS ${(I.pnl>=0?'+':'')}${f(I.pnl)} (${I.wipes}w)  ·  OOS ${(O.pnl>=0?'+':'')}${f(O.pnl)} (${O.wipes}w)`); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
