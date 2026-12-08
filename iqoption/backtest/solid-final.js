// SOLID RESEARCH phase 5 — FINAL config selection. Realistic rosters (live 13-digital, 10-OTC-blitz),
// candidate gate stacks, LS_PAUSE on/off → L7 kill@6 replay + EV at measured payouts (0.885 digital / 0.90 OTC).
// Also sensitivity: live-measured +2.8pp WR uplift applied as win-flip bonus (Monte Carlo, 200 reps).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const ASSETS = D.assets;
const DIGITAL = [1383,2127,2155,2168,2181,2201,2298,2304,2323,2402,2404,2438,2448];
const OTC10 = [2452,2451,2443,2415,2448,2265,1975,2149,2313,2319];
function emaArr(a,n){const k=2/(n+1);const o=new Array(a.length);let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o[i]=e;}return o;}
function smaAt(a,i,n){if(i+1<n)return null;let s=0;for(let k=i-n+1;k<=i;k++)s+=a[k];return s/n;}
// build FCB F1 signal set with features (same as sweep)
const signals = [];
let tMin = Infinity, tMax = -Infinity;
for (const idS of Object.keys(D.bars)) {
  const id = Number(idS);
  const raw = D.bars[idS]; if (!raw || raw.length < 300) continue;
  const M = new Map(); for (const b of raw) M.set(b[0], b);
  const F = raw.map(b=>b[0]), O = raw.map(b=>b[1]), H = raw.map(b=>b[2]), L = raw.map(b=>b[3]), C = raw.map(b=>b[4]);
  const atr = new Array(raw.length).fill(null); { let a=null; for(let i=1;i<raw.length;i++){const tr=Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1]));a=a==null?tr:(a*13+tr)/14;if(i>=14)atr[i]=a;} }
  for (let i = 125, len = raw.length; i < len - 2; i++) {
    const t = F[i]; if (F[i-1] !== t-60 || F[i+1] !== t+60) continue;
    const oB=O[i],cB=C[i],oA=O[i-1],cA=C[i-1];
    let upper=null,lower=null;
    for (let k=2;k<=120&&(upper==null||lower==null);k++){const j=t-k*60;
      const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
      if(!a||!a1||!a2||!p1||!p2)continue;
      if(upper==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])upper=a[2];
      if(lower==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lower=a[3];}
    let dir=null;
    if(lower!=null&&cA<lower&&cA<oA&&cB>oB&&cB<lower)dir='LOWER';
    else if(upper!=null&&cA>upper&&cA>oA&&cB<oB&&cB>upper)dir='HIGHER';
    if(!dir)continue;
    const nxt=M.get(t+60); if(!nxt||nxt[4]===cB)continue;
    const win=dir==='LOWER'?nxt[4]<cB:nxt[4]>cB;
    const cmoAt=(endI,nn)=>{let su=0,sd=0;for(let k=0;k<nn;k++){const d=C[endI-k]-C[endI-k-1];if(d>0)su+=d;else sd+=-d;}const den=su+sd;return den===0?0:100*(su-sd)/den;};
    const cmo9=cmoAt(i,9);
    const at=atr[i];
    let run=0;for(let k=i-1;k>i-12&&k>=0;k--){const g=C[k]>O[k]?1:C[k]<O[k]?-1:0;const gA=cA>oA?1:-1;if(g===gA)run++;else break;}
    signals.push({id,t,dir,win,
      cmoOk:(dir==='HIGHER'?cmo9<=50:cmo9>=-50),
      bodyA1:at!=null&&Math.abs(cA-oA)/at>=1,
      run2:run<=2});
    if(t<tMin)tMin=t; if(t>tMax)tMax=t;
  }
}
signals.sort((a,b)=>a.t-b.t||a.id-b.id);
const days=(tMax-tMin)/86400;
const SPLIT=tMin+(tMax-tMin)*0.6;

function replay(sigs,{lsPause=0,pauseSec=900,pay=0.885,flip=0,seed=1}={}){
  // flip: probability of converting a LOSS to WIN (models live-vs-sim uplift). Deterministic LCG for repro.
  let rng=seed>>>0; const rand=()=>{rng=(1103515245*rng+12345)>>>0;return rng/4294967296;};
  let busy=0,pauseUntil=0,streak=0,kills=0,trades=0,W=0;
  let bal=1,u=0.005476,m=2.155,rung=0,bal0=1,peak=1,minRel=1,maxStreak=0;
  for(const s of sigs){
    if(s.t<busy||s.t<pauseUntil)continue;
    busy=s.t+120; trades++;
    let win=s.win; if(!win&&flip>0&&rand()<flip)win=true;
    const stake=Math.min(bal,u*bal0*Math.pow(m,rung));
    if(win){W++;bal+=pay*stake;streak=0;rung=0;bal0=bal;}
    else{bal-=stake;streak++;rung++;
      if(streak>maxStreak)maxStreak=streak;
      if(lsPause&&streak===lsPause)pauseUntil=s.t+pauseSec;
      if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}}
    if(bal>peak)peak=bal; if(bal/peak<minRel)minRel=bal/peak;
  }
  return {trades,W,wr:trades?100*W/trades:0,kills,maxStreak,bal,dd:(1-minRel)*100};
}
function mc(sigs,opts,reps=200){
  const agg={kills:0,bal:0,wr:0,trades:0};
  for(let r=0;r<reps;r++){const o=replay(sigs,{...opts,seed:r+1});agg.kills+=o.kills;agg.bal+=o.bal;agg.wr+=o.wr;agg.trades=o.trades;}
  return {kills:agg.kills/reps,bal:agg.bal/reps,wr:agg.wr/reps,trades:agg.trades};
}
const fmtD=k=>k>0?(days/k).toFixed(1):'>'+days.toFixed(0);
function report(label,sigs,pay){
  const wrAll=100*sigs.filter(s=>s.win).length/sigs.length;
  const oos=sigs.filter(s=>s.t>=SPLIT); const wrOOS=oos.length?100*oos.filter(s=>s.win).length/oos.length:0;
  const r0=replay(sigs,{pay});
  const r1=replay(sigs,{pay,lsPause:3});
  // live-uplift sensitivity: flip chosen so effective WR ≈ simWR+2.8pp → flip=(0.028)/(1-wr)
  const flip=0.028/(1-wrAll/100);
  const r2=mc(sigs,{pay,lsPause:3,flip});
  console.log(`${label.padEnd(44)} n=${String(sigs.length).padStart(5)} (${(sigs.length/days).toFixed(0).padStart(3)}/d) WR ${wrAll.toFixed(1)}% (OOS ${wrOOS.toFixed(1)}%)`);
  console.log(`    plain:        ${String(r0.trades).padStart(5)}tr taken · kills ${String(r0.kills).padStart(2)} (1 per ${fmtD(r0.kills)}d) · bal x${r0.bal.toFixed(2)}`);
  console.log(`    +LS_PAUSE=3:  ${String(r1.trades).padStart(5)}tr taken · kills ${String(r1.kills).padStart(2)} (1 per ${fmtD(r1.kills)}d) · bal x${r1.bal.toFixed(2)}`);
  console.log(`    +live-uplift: ${String(r2.trades).padStart(5)}tr taken · kills ${r2.kills.toFixed(1)} (1 per ${(days/Math.max(r2.kills,.01)).toFixed(1)}d) · eff WR ${r2.wr.toFixed(1)}% · bal x${r2.bal.toFixed(2)}   [MC200: sim WR + 2.8pp live delta]`);
}
console.log(`\n===== SOLID FINAL · ${days.toFixed(1)}d replay · L7 u=0.548% m=2.155 kill@6 · digital pay 0.885 =====\n`);
const dig=new Set(DIGITAL), otc=new Set(OTC10);
const S_dig=signals.filter(s=>dig.has(s.id));
const S_otc=signals.filter(s=>otc.has(s.id));
console.log('--- LIVE ROSTER (13 digital) ---');
report('FCB+CMO50 (deployed config that died)',S_dig.filter(s=>s.cmoOk),0.885);
report('FCB+CMO50+bodyA>=1ATR',S_dig.filter(s=>s.cmoOk&&s.bodyA1),0.885);
report('FCB+CMO50+bodyA>=1ATR+run<=2',S_dig.filter(s=>s.cmoOk&&s.bodyA1&&s.run2),0.885);
console.log('\n--- OTC-BLITZ ROSTER (10 OTC, pay 0.90) ---');
report('FCB+CMO50',S_otc.filter(s=>s.cmoOk),0.90);
report('FCB+CMO50+bodyA>=1ATR+run<=2',S_otc.filter(s=>s.cmoOk&&s.bodyA1&&s.run2),0.90);
console.log('\n--- EV math (per ladder cycle, gain≈pay*0.548%, kill cost 47.4% of bal) ---');
for(const p of [50,52,52.9,54,56,58]){const q=Math.pow(1-p/100,6)*100;
  console.log(`  entry WR ${String(p).padStart(4)}% → P(kill/cycle) ${q.toFixed(2)}% · cycles between kills ${(100/q).toFixed(0)} · EV/cycle @pay.885 ${((1-q/100)*0.485-q/100*47.4).toFixed(3)}%`);}
console.log('');
