// OVERFIT CHECK — 2026-07-09 (user: "is ML_KEEP / ML_KEEP_RUNGS overfitting?")
// Clean test: prequential scores (decision BEFORE learning), split each DAY separately —
// does the top-half of scores beat the bottom-half on most days? If the ranking is noise,
// per-day spreads scatter around 0. Also: day-by-day wipe counts for the rung policy vs flat
// (the -58% wipe claim rests on 8-vs-19 rare events — check its day-level consistency).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:1,2451:1,2443:1,2415:1,2448:1,2265:1,1975:1,2149:1,2313:1,2319:1};
const FEATS = ['runLen','runMoveAtr','lastBodyR','runBodyAvgR','wickAgainst','accel','zClose','cv20','trendAlign','dir','roc5','hourSin','hourCos','prevOppLen','samecol240'];
const LR = 0.02, L2 = 0.001;

// rebuild signals+features (same as rf-ml-seed)
const sigs = [];
for (const idS of Object.keys(bars)) {
  if (!NAMES[idS]) continue;
  const raw = bars[idS]; const b10 = new Map(); for (const b of raw) b10.set(b[0], b);
  const t0 = Math.ceil(raw[0][0]/60)*60, t1 = Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M = [];
  for (let t = t0; t <= t1; t += 60) { const f = b10.get(t), l = b10.get(t+50); if (!f||!l) continue;
    let h=-Infinity,lo=Infinity; for(let k=0;k<60;k+=10){const b=b10.get(t+k); if(b){h=Math.max(h,b[2]);lo=Math.min(lo,b[3]);}}
    M.push({t,o:f[1],h,l:lo,c:l[4]}); }
  const atr=[],body30=[],sma10=[],sma20=[],sd20=[],sc240=[];
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const tr=i?Math.max(M[i].h-M[i].l,Math.abs(M[i].h-M[i-1].c),Math.abs(M[i].l-M[i-1].c)):M[i].h-M[i].l; q.push(tr);s+=tr; if(q.length>14)s-=q.shift(); atr[i]=q.length===14?s/14:null; } }
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const b=Math.abs(M[i].c-M[i].o); q.push(b);s+=b; if(q.length>30)s-=q.shift(); body30[i]=q.length===30?s/30:null; } }
  { const pre=[0]; for(let i=0;i<M.length;i++)pre.push(pre[i]+M[i].c);
    for(let i=0;i<M.length;i++){ sma10[i]=i>=9?(pre[i+1]-pre[i-9])/10:null; if(i>=19){ sma20[i]=(pre[i+1]-pre[i-19])/20; let ss=0; for(let k=i-19;k<=i;k++){const d=M[k].c-sma20[i];ss+=d*d;} sd20[i]=Math.sqrt(ss/20);} else {sma20[i]=null;sd20[i]=null;} } }
  { let q=[],s=0; for(let i=1;i<M.length;i++){ const a=Math.sign(M[i-1].c-M[i-1].o),b=Math.sign(M[i].c-M[i].o); if(a&&b){const same=a===b?1:0;q.push(same);s+=same;if(q.length>240)s-=q.shift();} sc240[i]=q.length===240?s/240:null; } }
  for (let i=3;i<M.length-1;i++){
    if (M[i+1].t!==M[i].t+60) continue;
    let col=null,run=0;
    for(let k=i;k>=0;k--){const c=Math.sign(M[k].c-M[k].o); if(!c)break; if(col==null)col=c; if(c!==col)break; run++;}
    if(run!==3) continue;
    if(!atr[i]||!body30[i]||!sd20[i]||sc240[i]==null) continue;
    let opp=0; for(let k=i-run;k>=0;k--){const c=Math.sign(M[k].c-M[k].o); if(!c||c===col)break; opp++;}
    const first=M[i-run+1],last=M[i];
    const lb=Math.abs(last.c-last.o),fb=Math.abs(first.c-first.o);
    const wick=col>0?last.h-Math.max(last.o,last.c):Math.min(last.o,last.c)-last.l;
    const hr=(M[i].t%86400)/3600;
    const e=M[i+1]; if(e.c===e.o) continue;
    sigs.push({t:e.t, win:(col>0?e.c>e.o:e.c<e.o)?1:0, f:{
      runLen:3, runMoveAtr:Math.abs(last.c-first.o)/atr[i], lastBodyR:lb/body30[i],
      runBodyAvgR:(Math.abs(M[i-2].c-M[i-2].o)+Math.abs(M[i-1].c-M[i-1].o)+lb)/3/body30[i],
      wickAgainst:lb>0?wick/lb:0, accel:fb>0?Math.min(lb/fb,5):1, zClose:(last.c-sma20[i])/sd20[i]*col,
      cv20:sd20[i]/sma20[i]*10000, trendAlign:(sma10[i]-sma20[i])/atr[i]*col, dir:col,
      roc5:i>=5?(last.c-M[i-5].c)/atr[i]*col:0, hourSin:Math.sin(2*Math.PI*hr/24), hourCos:Math.cos(2*Math.PI*hr/24),
      prevOppLen:Math.min(opp,6), samecol240:sc240[i]}});
  }
}
sigs.sort((a,b)=>a.t-b.t);
const cut=Math.floor(sigs.length*0.4);
const mu=FEATS.map((k,j)=>sigs.slice(0,cut).reduce((s,x)=>s+x.f[k],0)/cut);
const sd=FEATS.map((k,j)=>{const v=sigs.slice(0,cut).reduce((s,x)=>s+(x.f[k]-mu[j])**2,0)/cut; return Math.sqrt(v)||1;});

// prequential scoring
let w=FEATS.map(()=>0), b=0;
for (const s of sigs) {
  const z=FEATS.map((k,j)=>(s.f[k]-mu[j])/sd[j]);
  let a=b; for(let j=0;j<z.length;j++)a+=w[j]*z[j];
  s.p=1/(1+Math.exp(-a));
  const g=s.p-s.win;
  for(let j=0;j<w.length;j++)w[j]-=LR*(g*z[j]+L2*w[j]); b-=LR*g;
}
// per-day top-half vs bottom-half (median split within day, post-warmup)
const warm=sigs.slice(1000);
const byDay={};
for(const s of warm){ const d=new Date(s.t*1000).toISOString().slice(0,10); (byDay[d]=byDay[d]||[]).push(s); }
console.log('\n===== per-day: top-half scored vs bottom-half (prequential, median split within day) =====');
console.log('  day          n     topWR    botWR    spread');
let pos=0, tot=0, sumSpread=0;
for(const [d,a] of Object.entries(byDay)){
  if(a.length<200) continue;
  const so=a.slice().sort((x,y)=>x.p-y.p);
  const bot=so.slice(0,so.length>>1), top=so.slice(so.length>>1);
  const tw=100*top.filter(s=>s.win).length/top.length, bw=100*bot.filter(s=>s.win).length/bot.length;
  const sp=tw-bw; sumSpread+=sp; tot++; if(sp>0)pos++;
  console.log(`  ${d}  ${String(a.length).padStart(5)}  ${tw.toFixed(1).padStart(6)}%  ${bw.toFixed(1).padStart(6)}%  ${sp>=0?'+':''}${sp.toFixed(1)}pp`);
}
console.log(`\n  days with positive spread: ${pos}/${tot} · mean spread ${(sumSpread/tot).toFixed(2)}pp`);
console.log(`  (if ranking were noise: ~${(tot/2).toFixed(0)}/${tot} positive, mean ~0)`);
