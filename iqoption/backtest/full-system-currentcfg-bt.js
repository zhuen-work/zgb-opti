// RESEARCH: FULL-SYSTEM equity sim replicating the CURRENT live config (2026-06-19), TODAY by default.
// Entry (matches evalAssetBB): BB(20, BB_K=1) breakout (close beyond 1σ) + COLOUR run 3-4 (consecutive same-colour
//   candles incl below-band, broken by opposite) + EXPAND filter (band width rising vs 3 ago) + 3σ EXHAUSTION gate
//   (skip if close beyond 3σ) + BB_MIN_WIDTH.
// Recovery: seq0 (OFF) — each recovery leg rides the next fresh BB signal, SEQ0_NO_RETRY skips the just-lost asset.
// L6 ladder, wipe@streak6, session caps (5 wins / 45 min / danger@4), re-deposit on wipe. TODAY=1 (default) or full.
const { chromium } = require('playwright-core');
const ASSETS = { 1941:'ETH/USD', 1978:'SOL/USD', 2048:'AUS200', 2093:'GER30/UK100', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2436:'USD/PHP', 2452:'OpenAI' };
const PAYOUTS = { 1941:0.88, 1978:0.88, 2048:0.88, 2093:0.88, 2299:0.88, 2432:0.88, 2434:0.88, 2436:0.88, 2452:0.94 };
const IDS=Object.keys(ASSETS).map(Number); const BLOCKS=Number(process.env.BLOCKS||16);
const TODAY=process.env.TODAY!=='0';  // default TODAY
const OFFSETS=TODAY?[0]:(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=TODAY?1:Number(process.env.ISWINS||4);
const BB_K=Number(process.env.BB_K||1), BB_KE=Number(process.env.BB_K_EXHAUST||3), N=20;
const RMIN=Number(process.env.BB_RUN_MIN||3), RMAX=Number(process.env.BB_RUN_MAX||4), BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003);
const EXPAND=process.env.BB_EXPAND!=='0';
const UNIT=0.029375, MULT=2.1525, MAX_STREAK=6, TIER=2.5, START=Number(process.env.START||219);
const MAX_WINS=5, DANGER_AT=4, SESSION_MIN=45;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
function bandAt(C,i,K){ if(i<N-1)return null; let s=0; for(let j=i-N+1;j<=i;j++)s+=C[j]; const m=s/N; let v=0; for(let j=i-N+1;j<=i;j++)v+=(C[j]-m)**2; const sd=Math.sqrt(v/N); return {m,sd,up:m+K*sd,lo:m-K*sd,w:m>0?(K*sd)/m:0}; }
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
  const colAt=(O,C,k)=>{const o=O[k],c=C[k];return c>o?'GREEN':c<o?'RED':'DOJI';};
  const nowMs=Date.now(); const todayStart=Math.floor((Math.floor((nowMs+8*3600*1000)/86400000)*86400000-8*3600*1000)/1000);
  const ac={pnl:0,base:0,win:0,loss:0,wipes:0,recN:0,recMin:0,bywin:0,perW:{},perN:{}}; for(const id of IDS){ac.perW[id]=0;ac.perN[id]=0;}
  let bal=START, sIdx=0, winCount=0, sessionStart=null, totSig=0;

  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]);
    const A={}; const signals=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],o:e[1].o,c:e[1].c})); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); A[id]={arr,C,O};
      for(let i=N;i<C.length-1;i++){ if(TODAY&&arr[i].from<todayStart)continue;
        const bd=bandAt(C,i,BB_K); if(!bd||bd.w<BB_MIN_WIDTH)continue;
        let dir=null; if(C[i]>bd.up)dir='HIGHER'; else if(C[i]<bd.lo)dir='LOWER'; if(!dir)continue;
        // exhaustion gate
        if(BB_KE>0){ const exh = dir==='HIGHER' ? (C[i]>bd.m+BB_KE*bd.sd) : (C[i]<bd.m-BB_KE*bd.sd); if(exh)continue; }
        // colour run 3-4
        const want=dir==='HIGHER'?'GREEN':'RED'; let run=0; for(let k=0;i-k>=0;k++){ if(colAt(O,C,i-k)===want)run++; else break; } if(run<RMIN||run>RMAX)continue;
        // expand: band width now > 3 ago
        if(EXPAND){ const b3=bandAt(C,i-3,BB_K); if(!b3)continue; const bwN=bd.m>0?(2*BB_K*bd.sd)/bd.m:0, bw3=b3.m>0?(2*BB_K*b3.sd)/b3.m:0; if(!(bwN>bw3))continue; }
        if(C[i+1]===C[i])continue; const won=(dir==='HIGHER')===(C[i+1]>C[i]);
        signals.push({from:arr[i].from,id,idx:i,dir,win:won}); }
    }
    signals.sort((a,b)=>a.from-b.from); totSig+=signals.length;
    const nextSig=(minFrom,skipId)=>{ let lo=0,hi=signals.length; while(lo<hi){const m=(lo+hi)>>1; if(signals[m].from<=minFrom)lo=m+1; else hi=m;} for(let j=lo;j<signals.length;j++){ if(skipId!=null && signals[j].id===skipId)continue; return j; } return -1; };
    // walk the bankroll (single continuous run; payout per asset)
    while(sIdx<signals.length){ const sig=signals[sIdx];
      if(sessionStart==null) sessionStart=sig.from;
      let base=roundCent(UNIT*Math.floor(bal/TIER)); if(base<0.01)base=0.01; ac.base++;
      const pay=PAYOUTS[sig.id]||0.88;
      ac.perN[sig.id]++; if(sig.win)ac.perW[sig.id]++;
      if(sig.win){ const p=roundCent(base*pay); bal+=p; ac.pnl+=p; ac.win++; winCount++;
        if(winCount>=MAX_WINS||(sig.from-sessionStart)/60>=SESSION_MIN){winCount=0;sessionStart=null;}
        sIdx=Math.max(sIdx+1, nextSig(A[sig.id].arr[sig.idx+1]?A[sig.id].arr[sig.idx+1].from:sig.from)); continue; }
      bal-=base; ac.pnl-=base; ac.loss++;
      // seq0 recovery: ride next fresh signal, skip last-loss asset
      let streak=1, lastLoss=sig.id, stake=base, endFrom=A[sig.id].arr[sig.idx+1]?A[sig.id].arr[sig.idx+1].from:sig.from+60, wiped=false, guard=0;
      let scanFrom=endFrom; const from0=sig.from;
      while(streak<MAX_STREAK){ if(++guard>3000)break;
        stake=(streak>=MAX_STREAK-1)?floorCent(bal):roundCent(stake*MULT); if(stake<0.01)stake=0.01;
        const ni=nextSig(scanFrom-1, lastLoss); if(ni<0)break; const ns=signals[ni];
        const npay=PAYOUTS[ns.id]||0.88; ac.perN[ns.id]++; if(ns.win)ac.perW[ns.id]++;
        if(ns.win){ const p=roundCent(stake*npay); bal+=p; ac.pnl+=p; ac.win++; endFrom=ns.from; ac.recN++; ac.recMin+=(ns.from-from0)/60;
          winCount++; if(streak>=DANGER_AT||winCount>=MAX_WINS||(ns.from-sessionStart)/60>=SESSION_MIN){winCount=0;sessionStart=null;} break; }
        bal-=stake; ac.pnl-=stake; ac.loss++; streak++; lastLoss=ns.id; endFrom=ns.from; scanFrom=A[ns.id].arr[ns.idx+1]?A[ns.id].arr[ns.idx+1].from:ns.from+60; if(streak>=MAX_STREAK)wiped=true;
      }
      if(wiped){ ac.wipes++; bal=START; winCount=0; sessionStart=null; }
      sIdx=Math.max(sIdx+1, nextSig(endFrom));
    }
  }
  const f=x=>x.toFixed(2); const tt=ac.win+ac.loss; const wr=tt?100*ac.win/tt:0; const w1k=ac.base?1000*ac.wipes/ac.base:0;
  console.log(`\n=== CURRENT CONFIG full-system · ${TODAY?'TODAY':'full history'} · K${BB_K} band + colour-run ${RMIN}-${RMAX} + exh ${BB_KE}σ + expand ${EXPAND?'on':'off'} · seq0 · L6 · start $${START} ===\n`);
  console.log(`  base trades: ${ac.base} · all trades W/L: ${ac.win}/${ac.loss} (${f(wr)}% win)`);
  console.log(`  net P&L: ${ac.pnl>=0?'+':''}$${f(ac.pnl)} · wipes: ${ac.wipes} (${f(w1k)}/1k) · avg-rec-min: ${ac.recN?f(ac.recMin/ac.recN):'-'} · signals: ${totSig}`);
  console.log(`\n  --- per-asset WR (all trades) ---`);
  for(const id of IDS){ if(ac.perN[id]>0) console.log(`  ${ASSETS[id].padEnd(12)} ${ac.perW[id]}/${ac.perN[id]} (${(100*ac.perW[id]/ac.perN[id]).toFixed(0)}%)`); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
