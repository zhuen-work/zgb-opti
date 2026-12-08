// RUNG-AWARE ML RECOVERY POLICY — 2026-07-09 (goal: smarter L6 recovery via ML)
// Idea: the deeper the martingale rung, the more $ at risk — demand a HIGHER ML score quantile before taking
// a recovery leg. Rung 0 = keep 0.4 (current); rung 1-2 = keep 0.25; rung 3+ = keep 0.10 (top decile only).
// Cost: recovery waits longer at depth (fine — LOSS_COOLDOWN already spaces it). Benefit (hypothesis): fewer
// ladder deaths, because deep rungs only fire on the model's best signals.
// Honest guard: prequential AUC is ~0.50, so this may do nothing — measure, don't assume.
// Replay: full L6 ladder sim (UNIT 0.0146875, MULT 2.1525, TIER 1.25, $1 min, no-kill to rung 5 all-in),
// online model learning on ALL signals (self-label), decisions BEFORE learning. 7d cache, 10 assets.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const FEATS = ['runLen','runMoveAtr','lastBodyR','runBodyAvgR','wickAgainst','accel','zClose','cv20','trendAlign','dir','roc5','hourSin','hourCos','prevOppLen','samecol240'];
const LR = 0.02, L2 = 0.001;
const pct=(w,n)=>n?(100*w/n).toFixed(2)+'%':'-';

// ---- signals with features (same math as rf-ml-seed.js, fresh-only runs like live) ----
const sigs=[];
for (const idS of Object.keys(bars)) {
  const id=Number(idS); if(!NAMES[id]) continue;
  const raw=bars[idS]; const b10=new Map(); for(const b of raw) b10.set(b[0],b);
  const minT0=Math.ceil(raw[0][0]/60)*60, minT1=Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M=[];
  for(let t=minT0;t<=minT1;t+=60){ const f=b10.get(t),l=b10.get(t+50); if(!f||!l) continue;
    let h=-Infinity,lo=Infinity; for(let k=0;k<60;k+=10){const b=b10.get(t+k); if(b){h=Math.max(h,b[2]);lo=Math.min(lo,b[3]);}}
    M.push({t,o:f[1],h,l:lo,c:l[4]}); }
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
    if(run!==3) continue;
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
const cut=Math.floor(sigs.length*0.4);
const mu=FEATS.map(()=>0), sd=FEATS.map(()=>0);
for(let j=0;j<FEATS.length;j++){ let s=0; for(let i=0;i<cut;i++) s+=sigs[i].f[FEATS[j]]; mu[j]=s/cut;
  let v=0; for(let i=0;i<cut;i++){const d=sigs[i].f[FEATS[j]]-mu[j]; v+=d*d;} sd[j]=Math.sqrt(v/cut)||1; }
console.log(`signals: ${sigs.length} · base WR ${pct(sigs.filter(s=>s.win).length,sigs.length)}\n`);

// ---- ladder replay with policy ----
// policy: keepAt(rung) -> quantile of trailing score distribution required. cooldownSec applies post-loss (streak>0).
function replay(keepAt, cooldownSec, lsPauseAt) {
  let w=FEATS.map(()=>0), b=0;
  const zv=f=>FEATS.map((k,j)=>(f[k]-mu[j])/sd[j]);
  const buf=[];
  const UNIT=0.0146875, MULT=2.1525, TIER=1.25, MAXR=6;
  let bal=100, anchor=100, rung=0, busy=0, lastLossT=null;
  let n=0, wN=0, deep={3:0,4:0,5:0,6:0}, wipes=0, waitSum=0, waitN=0, lastSettleT=null;
  const rungStats={};
  for(const s of sigs){
    const z=zv(s.f); let a=b; for(let j=0;j<z.length;j++)a+=w[j]*z[j];
    const p=1/(1+Math.exp(-a));
    // decide (before learning)
    let take = s.t>=busy;
    if(take && cooldownSec && rung>0 && lastLossT!=null && (s.t-lastLossT)<cooldownSec) take=false;
    if(take && buf.length>=200){
      const keep=keepAt(rung);
      const so=buf.slice(-2000).slice().sort((x,y)=>x-y);
      const thr=so[Math.min(so.length-1,Math.floor(so.length*(1-keep)))];
      if(p<thr) take=false;
    }
    buf.push(p);
    if(take){
      if(rung>0 && lastSettleT!=null){ waitSum+=(s.t-lastSettleT)/60; waitN++; }
      const stake=Math.max(1, Math.min(bal, +(UNIT*anchor*Math.pow(MULT,rung)).toFixed(2)));
      n++; busy=s.t+60; lastSettleT=s.t+60;
      const rs=rungStats[rung]=rungStats[rung]||[0,0]; rs[1]++;
      if(s.win){ wN++; rs[0]++; bal+=0.88*stake; rung=0; anchor=bal; }
      else { bal-=stake; rung++; lastLossT=s.t+60;
        for(const d of [3,4,5,6]) if(rung===d) deep[d]++;
        if(lsPauseAt && rung>=lsPauseAt) busy=Math.max(busy, s.t+60+900);   // 15-min ls-pause at streak>=N (re-fires each deeper loss)
        if(rung>=MAXR || bal<1){ wipes++; rung=0; anchor=bal=100; }  // wipe -> re-seed (count events)
      }
    }
    // learn on all signals
    const g=p-s.win; for(let j=0;j<w.length;j++) w[j]-=LR*(g*z[j]+L2*w[j]); b-=LR*g;
  }
  return {n,wN,deep,wipes,avgWaitMin:waitN?waitSum/waitN:0,rungStats};
}

console.log('policy                              trades   WR      s3/1k  s4/1k  s5/1k  WIPES  wait@rung(min)  rungWR 0/1/2/3+');
const POLICIES = {
  'flat keep0.4 (current)':          { keep: r=>0.4, cd: 0 },
  'flat keep0.4 + cd120 (live now)': { keep: r=>0.4, cd: 120 },
  'rung: .4/.25/.25/.10 + cd120':    { keep: r=>r===0?0.4:r<=2?0.25:0.10, cd: 120 },
  'rung: .4/.3/.2/.1 + cd120':       { keep: r=>[0.4,0.3,0.2,0.1][Math.min(r,3)], cd: 120 },
  'rung: .5/.25/.12/.06 + cd120':    { keep: r=>[0.5,0.25,0.12,0.06][Math.min(r,3)], cd: 120 },
  'rung: .5/.25/.12/.06 + cd0':      { keep: r=>[0.5,0.25,0.12,0.06][Math.min(r,3)], cd: 0 },
  'rung: .5/.25/.12/.06 + cd60':     { keep: r=>[0.5,0.25,0.12,0.06][Math.min(r,3)], cd: 60 },
  'rung+cd120+lsp3 (LIVE NOW)':      { keep: r=>[0.5,0.25,0.12,0.06][Math.min(r,3)], cd: 120, lsp: 3 },
  'rung+cd120+lsp4':                 { keep: r=>[0.5,0.25,0.12,0.06][Math.min(r,3)], cd: 120, lsp: 4 },
  'inverse (loose at depth) .4/.6/.8': { keep: r=>r===0?0.4:r<=2?0.6:0.8, cd: 120 },  // control: if selection is noise, this ties
};
for(const [name,P] of Object.entries(POLICIES)){
  const r=replay(P.keep,P.cd,P.lsp);
  const k=d=>(1000*r.deep[d]/r.n).toFixed(1);
  const rw=[0,1,2,3].map(x=>{ if(x<3){const s=r.rungStats[x];return s?pct(s[0],s[1]):'-';}
    let W=0,N=0; for(const q of Object.keys(r.rungStats)) if(+q>=3){W+=r.rungStats[q][0];N+=r.rungStats[q][1];} return N?pct(W,N):'-'; });
  console.log(`${name.padEnd(35)} ${String(r.n).padStart(6)}  ${pct(r.wN,r.n)}  ${k(3).padStart(5)}  ${k(4).padStart(5)}  ${k(5).padStart(5)}  ${String(r.wipes).padStart(4)}   ${r.avgWaitMin.toFixed(1).padStart(5)}         ${rw.join(' / ')}`);
}
