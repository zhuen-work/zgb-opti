// MA / PSAR GATE TEST — 2026-07-09 (user: "does an MA gate or PSAR help improve winrate or prevent the 3-4 loss streaks?")
// Gates tested on fresh-only run3-follow signals (live config), global one-position replay with cd120 (live):
//   MA:    run direction must ALIGN with SMA10>SMA20 trend (green run needs MA10>MA20; red needs MA10<MA20)
//   PSAR:  run direction must align with Parabolic SAR trend (0.02/0.2 on 1-min candles)
// Metrics: WR, deep-streak rates, trades — streaks are the question, not just the mean.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const pct=(w,n)=>n?(100*w/n).toFixed(2)+'%':'-';
const ci=n=>n?(196*Math.sqrt(.25/n)).toFixed(2):'-';

function psarArr(M){ // standard PSAR on 1-min candles; returns up[] boolean per index
  const up=new Array(M.length).fill(null);
  if(M.length<3) return up;
  let bull=M[1].c>M[0].c, af=0.02, ep=bull?M[1].h:M[1].l, sar=bull?M[0].l:M[0].h;
  for(let i=2;i<M.length;i++){
    sar=sar+af*(ep-sar);
    if(bull){ sar=Math.min(sar,M[i-1].l,M[i-2].l); if(M[i].l<sar){bull=false;sar=ep;ep=M[i].l;af=0.02;} else if(M[i].h>ep){ep=M[i].h;af=Math.min(af+0.02,0.2);} }
    else    { sar=Math.max(sar,M[i-1].h,M[i-2].h); if(M[i].h>sar){bull=true;sar=ep;ep=M[i].h;af=0.02;} else if(M[i].l<ep){ep=M[i].l;af=Math.min(af+0.02,0.2);} }
    up[i]=bull;
  }
  return up;
}

const sigs=[];
for (const idS of Object.keys(bars)) {
  const id=Number(idS); if(!NAMES[id]) continue;
  const raw=bars[idS]; const b10=new Map(); for(const b of raw) b10.set(b[0],b);
  const minT0=Math.ceil(raw[0][0]/60)*60, minT1=Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M=[];
  for(let t=minT0;t<=minT1;t+=60){ const f=b10.get(t),l=b10.get(t+50); if(!f||!l) continue;
    let h=-Infinity,lo=Infinity; for(let k=0;k<60;k+=10){const b=b10.get(t+k); if(b){h=Math.max(h,b[2]);lo=Math.min(lo,b[3]);}}
    M.push({t,o:f[1],h,l:lo,c:l[4]}); }
  const pre=[0]; for(let i=0;i<M.length;i++) pre.push(pre[i]+M[i].c);
  const sma=(i,p)=>i>=p-1?(pre[i+1]-pre[i+1-p])/p:null;
  const up=psarArr(M);
  for(let i=3;i<M.length-1;i++){
    if(M[i+1].t!==M[i].t+60) continue;
    let col=null,run=0;
    for(let k=i;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c)break; if(col==null)col=c; if(c!==col)break; run++; }
    if(run!==3) continue;
    const e=M[i+1]; if(e.c===e.o) continue;
    const m10=sma(i,10), m20=sma(i,20);
    sigs.push({ id, t:e.t, win: col>0?e.c>e.o:e.c<e.o,
      maOk: m10!=null&&m20!=null ? (col>0? m10>m20 : m10<m20) : null,
      psOk: up[i]!=null ? (col>0? up[i] : !up[i]) : null });
  }
}
sigs.sort((a,b)=>a.t-b.t);

// per-signal WR conditional on each gate (all signals, no replay thinning)
console.log(`\nsignals: ${sigs.length} (fresh-only) · base WR ${pct(sigs.filter(s=>s.win).length,sigs.length)}\n`);
console.log('--- per-signal WR by gate state ---');
for(const [name,f] of [['MA aligned',s=>s.maOk===true],['MA OPPOSED',s=>s.maOk===false],['PSAR aligned',s=>s.psOk===true],['PSAR OPPOSED',s=>s.psOk===false],['BOTH aligned',s=>s.maOk===true&&s.psOk===true]]){
  const a=sigs.filter(f); const w=a.filter(s=>s.win).length;
  console.log(`  ${name.padEnd(14)} ${pct(w,a.length)} ±${ci(a.length)} (n=${a.length})`);
}

// global replay with cd120 (live config) under each gate
function replay(gate){
  let busy=0,lastLossT=null,streak=0,n=0,w=0,maxS=0; const deep={3:0,4:0,5:0,6:0};
  for(const s of sigs){
    if(s.t<busy) continue;
    if(streak>0 && lastLossT!=null && (s.t-lastLossT)<120) continue;
    if(!gate(s)) continue;
    busy=s.t+60; n++;
    if(s.win){w++;streak=0;} else {streak++;lastLossT=s.t+60;if(streak>maxS)maxS=streak;for(const d of[3,4,5,6])if(streak===d)deep[d]++;}
  }
  return {n,w,deep,maxS};
}
console.log('\n--- global replay (cd120, live config) ---');
console.log('  gate            trades   WR      s3/1k  s4/1k  s5/1k  max');
for(const [name,g] of [['none (live)',s=>true],['MA align',s=>s.maOk===true],['PSAR align',s=>s.psOk===true],['MA+PSAR',s=>s.maOk===true&&s.psOk===true],['MA align rung>0 only',null]]){
  let r;
  if(g) r=replay(g);
  else { // gate applies only to recovery legs (rung>0): base trades ungated
    let busy=0,lastLossT=null,streak=0,n=0,w=0,maxS=0; const deep={3:0,4:0,5:0,6:0};
    for(const s of sigs){ if(s.t<busy) continue;
      if(streak>0){ if(lastLossT!=null&&(s.t-lastLossT)<120) continue; if(s.maOk!==true) continue; }
      busy=s.t+60;n++;
      if(s.win){w++;streak=0;} else {streak++;lastLossT=s.t+60;if(streak>maxS)maxS=streak;for(const d of[3,4,5,6])if(streak===d)deep[d]++;} }
    r={n,w,deep,maxS};
  }
  const k=d=>(1000*r.deep[d]/r.n).toFixed(1);
  console.log(`  ${name.padEnd(15)} ${String(r.n).padStart(6)}  ${pct(r.w,r.n)}  ${k(3).padStart(5)}  ${k(4).padStart(5)}  ${k(5).padStart(5)}  ${r.maxS}`);
}
