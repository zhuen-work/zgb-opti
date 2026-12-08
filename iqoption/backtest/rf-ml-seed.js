// RF-ML SEED + PREQUENTIAL EVAL — 2026-07-08 (goal: ML take/skip/adapt layer for run-follow)
// Builds every run-follow signal (runLen>=3, follow dir) from the 7d 10s cache, computes 14 market-condition
// features, streams them CHRONOLOGICALLY through an online logistic (SGD, lr/l2 = FCB's 0.02/0.001):
//   - prequential scoring: each signal is scored BEFORE its label updates the model (honest online AUC)
//   - keep-replay: global one-position-at-a-time replay taking only signals above the adaptive score
//     threshold (keep top K of trailing 2000 scores) -> WR + deep-streak (>=4/>=5) rate vs take-all
//   - cold-asset gate replay (rolling per-asset WR<45% over last 40 -> skip)
// Writes logs/ml-state-rf.json (scorer-compatible: feats/mu/sd/w/b/lr/l2/scores/assets/flipHist) so the
// live model starts WARM (threshold + cold-gate + flip shadow all populated).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const FEATS = ['runLen','runMoveAtr','lastBodyR','runBodyAvgR','wickAgainst','accel','zClose','cv20','trendAlign','dir','roc5','hourSin','hourCos','prevOppLen','samecol240'];
const LR = 0.02, L2 = 0.001;
const pct=(w,n)=>n?(100*w/n).toFixed(2)+'%':'-';

// ---- build signals with features ----
const sigs=[];
for (const idS of Object.keys(bars)) {
  const id=Number(idS); if(!NAMES[id]) continue;
  const raw=bars[idS]; const b10=new Map(); for(const b of raw) b10.set(b[0],b);
  const minT0=Math.ceil(raw[0][0]/60)*60, minT1=Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M=[];
  for(let t=minT0;t<=minT1;t+=60){ const f=b10.get(t),l=b10.get(t+50); if(!f||!l) continue;
    let h=-Infinity,lo=Infinity; for(let k=0;k<60;k+=10){const b=b10.get(t+k); if(b){h=Math.max(h,b[2]);lo=Math.min(lo,b[3]);}}
    M.push({t,o:f[1],h,l:lo,c:l[4]}); }
  // indicators on 1-min closes
  const atr=new Array(M.length).fill(null), body30=new Array(M.length).fill(null),
        sma10=new Array(M.length).fill(null), sma20=new Array(M.length).fill(null), sd20=new Array(M.length).fill(null),
        sc240=new Array(M.length).fill(null);
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const tr=i?Math.max(M[i].h-M[i].l,Math.abs(M[i].h-M[i-1].c),Math.abs(M[i].l-M[i-1].c)):M[i].h-M[i].l;
      q.push(tr); s+=tr; if(q.length>14)s-=q.shift(); if(q.length===14)atr[i]=s/14; } }
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const b=Math.abs(M[i].c-M[i].o); q.push(b); s+=b; if(q.length>30)s-=q.shift(); if(q.length===30)body30[i]=s/30; } }
  { const pre=[0]; for(let i=0;i<M.length;i++) pre.push(pre[i]+M[i].c);
    for(let i=9;i<M.length;i++) sma10[i]=(pre[i+1]-pre[i-9])/10;
    for(let i=19;i<M.length;i++){ sma20[i]=(pre[i+1]-pre[i-19])/20; let ss=0; for(let k=i-19;k<=i;k++){const d=M[k].c-sma20[i];ss+=d*d;} sd20[i]=Math.sqrt(ss/20); } }
  { let q=[],s=0; for(let i=1;i<M.length;i++){ const a=Math.sign(M[i-1].c-M[i-1].o),b=Math.sign(M[i].c-M[i].o);
      if(a&&b){ const same=a===b?1:0; q.push(same); s+=same; if(q.length>240)s-=q.shift(); } if(q.length===240)sc240[i]=s/240; } }
  for(let i=3;i<M.length-1;i++){
    if(M[i+1].t!==M[i].t+60) continue;
    let col=null,run=0;
    for(let k=i;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c)break; if(col==null)col=c; if(c!==col)break; run++; }
    if(run<3) continue;
    if(atr[i]==null||body30[i]==null||sd20[i]==null||sc240[i]==null||!atr[i]||!body30[i]||!sd20[i]) continue;
    let opp=0; for(let k=i-run;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c||c===col)break; opp++; }
    const first=M[i-run+1], last=M[i];
    const lb=Math.abs(last.c-last.o), fb=Math.abs(first.c-first.o);
    const wick = col>0 ? last.h-Math.max(last.o,last.c) : Math.min(last.o,last.c)-last.l;
    const hr=(M[i].t%86400)/3600;
    const e=M[i+1]; if(e.c===e.o) continue;
    const win = col>0 ? e.c>e.o : e.c<e.o;
    sigs.push({ id, t:e.t, win:win?1:0, f:{
      runLen:Math.min(run,8), runMoveAtr:Math.abs(last.c-first.o)/atr[i], lastBodyR:lb/body30[i],
      runBodyAvgR:(()=>{let s=0;for(let k=i-run+1;k<=i;k++)s+=Math.abs(M[k].c-M[k].o);return s/run/body30[i];})(),
      wickAgainst:lb>0?wick/lb:0, accel:fb>0?Math.min(lb/fb,5):1, zClose:(last.c-sma20[i])/sd20[i]*(col>0?1:-1),
      cv20:sd20[i]/sma20[i]*10000, trendAlign:(sma10[i]-sma20[i])/atr[i]*(col>0?1:-1), dir:col,
      roc5:i>=5?(last.c-M[i-5].c)/atr[i]*(col>0?1:-1):0, hourSin:Math.sin(2*Math.PI*hr/24), hourCos:Math.cos(2*Math.PI*hr/24),
      prevOppLen:Math.min(opp,6), samecol240:sc240[i] } });
  }
}
sigs.sort((a,b)=>a.t-b.t);
console.log(`\nsignals: ${sigs.length} · base WR ${pct(sigs.filter(s=>s.win).length,sigs.length)}`);

// ---- mu/sd from first 40% ----
const cut=Math.floor(sigs.length*0.4);
const mu=FEATS.map(()=>0), sd=FEATS.map(()=>0);
for(let j=0;j<FEATS.length;j++){ let s=0; for(let i=0;i<cut;i++) s+=sigs[i].f[FEATS[j]]; mu[j]=s/cut;
  let v=0; for(let i=0;i<cut;i++){const d=sigs[i].f[FEATS[j]]-mu[j]; v+=d*d;} sd[j]=Math.sqrt(v/cut)||1; }

// ---- prequential stream ----
let w=FEATS.map(()=>0), b=0;
const zv=f=>FEATS.map((k,j)=>(f[k]-mu[j])/sd[j]);
const scoreOf=f=>{const z=zv(f); let a=b; for(let j=0;j<z.length;j++)a+=w[j]*z[j]; return {p:1/(1+Math.exp(-a)),z};};
const scoresBuf=[]; const assets={}; const flipHist=[];
const evalPts=[];  // {p,y,t,id} after warmup
let seen=0;
for(const s of sigs){
  const sc=scoreOf(s.f);
  if(seen>=1000) evalPts.push({p:sc.p,y:s.win,t:s.t,id:s.id});
  scoresBuf.push(sc.p); if(scoresBuf.length>4000) scoresBuf.splice(0,scoresBuf.length-2000);
  if(sc.p<0.42){ flipHist.push(s.win?0:1); if(flipHist.length>300) flipHist.shift(); }
  const g=sc.p-s.win;
  for(let j=0;j<w.length;j++) w[j]-=LR*(g*sc.z[j]+L2*w[j]);
  b-=LR*g;
  const h=assets[s.id]||(assets[s.id]=[]); h.push(s.win); if(h.length>40)h.shift();
  seen++;
}
// streaming AUC (rank-based) on eval points
{ const pos=evalPts.filter(e=>e.y===1).map(e=>e.p), neg=evalPts.filter(e=>e.y===0).map(e=>e.p);
  const all=[...pos.map(p=>[p,1]),...neg.map(p=>[p,0])].sort((a,b)=>a[0]-b[0]);
  let rank=1,sum=0; for(let i=0;i<all.length;i++){ let j=i; while(j+1<all.length&&all[j+1][0]===all[i][0])j++;
    const avg=(rank+rank+(j-i))/2; for(let k=i;k<=j;k++) if(all[k][1]===1) sum+=avg; rank+=j-i+1; i=j; }
  const auc=(sum-pos.length*(pos.length+1)/2)/(pos.length*neg.length);
  console.log(`prequential AUC (post-warmup, n=${evalPts.length}): ${auc.toFixed(4)}`); }

// ---- keep-replay: global one-position replay under adaptive threshold ----
function replay(keep, coldGate){
  const buf=[]; const ah={}; let busy=0, wN=0,n=0, streak=0, s4=0,s5=0, skipsLow=0, skipsCold=0;
  // re-stream with a FRESH model to keep it honest
  let w2=FEATS.map(()=>0), b2=0;
  for(const s of sigs){
    const z=zv(s.f); let a=b2; for(let j=0;j<z.length;j++)a+=w2[j]*z[j];
    const p=1/(1+Math.exp(-a));
    // decide BEFORE learning
    let take=true, reason='';
    if(buf.length>=200){ const so=buf.slice(-2000).slice().sort((x,y)=>x-y); const thr=so[Math.floor(so.length*(1-keep))];
      if(p<thr){take=false;reason='low';} }
    if(take&&coldGate){ const h=ah[s.id]||[]; if(h.length>=15 && h.reduce((x,y)=>x+y,0)/h.length<0.45){take=false;reason='cold';} }
    buf.push(p);
    if(take && s.t>=busy){ busy=s.t+60; n++; if(s.win)wN++;
      if(s.win)streak=0; else{streak++; if(streak===4)s4++; if(streak===5)s5++;} }
    else if(!take){ if(reason==='low')skipsLow++; else skipsCold++; }
    // learn on everything (self-label)
    const g=p-s.win; for(let j=0;j<w2.length;j++) w2[j]-=LR*(g*z[j]+L2*w2[j]); b2-=LR*g;
    const h=ah[s.id]||(ah[s.id]=[]); h.push(s.win); if(h.length>40)h.shift();
  }
  return {n,wN,s4,s5,skipsLow,skipsCold};
}
console.log('\nkeep-replay (global one-position, model learns on all, trades only above thr):');
console.log('  config           trades   WR      streak>=4  streak>=5  skips(low/cold)');
for(const [label,keep,cold] of [['take-all',1.0,false],['keep 0.6',0.6,false],['keep 0.5',0.5,false],['keep 0.4',0.4,false],['keep0.5+cold',0.5,true],['cold only',1.0,true]]){
  const r=replay(keep,cold);
  console.log(`  ${label.padEnd(15)} ${String(r.n).padStart(6)}  ${pct(r.wN,r.n)}  ${String(r.s4).padStart(6)}    ${String(r.s5).padStart(6)}    ${r.skipsLow}/${r.skipsCold}`);
}

// ---- write warm state ----
const state={v:1,created:'2026-07-08',seed:`prequential 7d/${sigs.length} run-follow sigs (10 OTC, 10s cache)`,
  feats:FEATS,mu,sd,w,b,lr:LR,l2:L2,scores:scoresBuf.slice(-2000).map(x=>Number(x.toFixed(6))),
  assets:Object.fromEntries(Object.entries(assets).map(([k,v])=>[k,v])),seen,liveSeen:0,flipHist};
fs.writeFileSync(path.join(__dirname,'..','logs','ml-state-rf.json'),JSON.stringify(state));
console.log(`\nwrote logs/ml-state-rf.json · ${FEATS.length} feats · seen ${seen} · scores ${state.scores.length} · flipHist ${flipHist.length} (${pct(flipHist.reduce((a,b)=>a+b,0),flipHist.length)} flip WR)`);
console.log('final |w| by feature:');
FEATS.map((f,j)=>({f,w:w[j]})).sort((a,b)=>Math.abs(b.w)-Math.abs(a.w)).forEach(x=>console.log(`  ${x.f.padEnd(14)} ${x.w>=0?'+':''}${x.w.toFixed(4)}`));
