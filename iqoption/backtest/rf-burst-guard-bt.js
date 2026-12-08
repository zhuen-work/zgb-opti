// BURST-GUARD TEST — 2026-07-08 late (after the 23:4x 4-loss chain into one market-wide impulse)
// Q: do (A) a post-loss cooldown and/or (B) a same-direction breadth gate reduce DEEP STREAKS
//    in the global one-position replay — without hurting WR?
// The mean-WR test said post-loss entries are neutral (50.86%) — but streaks are about CORRELATION
// between consecutive ladder rungs, not the mean. Measure the streak distribution directly.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const pct=(w,n)=>n?(100*w/n).toFixed(2)+'%':'-';

// build all run3-follow signals (fresh-only, matching live config) keyed by boundary time
const sigs=[];
for (const idS of Object.keys(bars)) {
  const id=Number(idS); if(!NAMES[id]) continue;
  const raw=bars[idS]; const b10=new Map(); for(const b of raw) b10.set(b[0],b);
  const minT0=Math.ceil(raw[0][0]/60)*60, minT1=Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M=[];
  for(let t=minT0;t<=minT1;t+=60){ const f=b10.get(t),l=b10.get(t+50); if(f&&l) M.push({t,o:f[1],c:l[4]}); }
  for(let i=3;i<M.length-1;i++){
    if(M[i+1].t!==M[i].t+60) continue;
    let col=null,run=0;
    for(let k=i;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c)break; if(col==null)col=c; if(c!==col)break; run++; }
    if(run!==3) continue;   // fresh-only, like live
    const e=M[i+1]; if(e.c===e.o) continue;
    sigs.push({ id, t:e.t, dir:col, win: col>0 ? e.c>e.o : e.c<e.o });
  }
}
sigs.sort((a,b)=>a.t-b.t);
// breadth per boundary: same-dir 3-run count at each entry time
const breadth=new Map();
for(const s of sigs){ const k=s.t+':'+s.dir; breadth.set(k,(breadth.get(k)||0)+1); }

function replay(o){
  let busy=0, lastLossT=null, streak=0, n=0, w=0;
  const deep={3:0,4:0,5:0,6:0}; let maxS=0;
  for(const s of sigs){
    if(s.t<busy) continue;
    if(o.cooldown && lastLossT!=null && streak>0 && (s.t-lastLossT)<o.cooldown) continue;  // post-loss spacing (streak only)
    if(o.maxBreadth && breadth.get(s.t+':'+s.dir)>o.maxBreadth) continue;                  // market-wide impulse gate
    busy=s.t+60; n++;
    if(s.win){ w++; streak=0; }
    else { streak++; lastLossT=s.t+60; if(streak>maxS)maxS=streak; for(const d of [3,4,5,6]) if(streak===d) deep[d]++; }
  }
  return {n,w,deep,maxS};
}

console.log('\n===== BURST GUARDS · run3-follow fresh-only · 10 assets · 7d · global one-position replay =====');
console.log('  config                          trades   WR      s>=3/1k  s>=4/1k  s>=5/1k  s>=6/1k  max');
const CFG={
  'baseline':                      {},
  'A: cooldown 90s post-loss':     {cooldown:90},
  'A2: cooldown 150s post-loss':   {cooldown:150},
  'B: breadth<=3 same-dir (of 10)':{maxBreadth:3},
  'B2: breadth<=2 same-dir':       {maxBreadth:2},
  'C: cooldown150 + breadth<=3':   {cooldown:150,maxBreadth:3},
};
for(const [name,o] of Object.entries(CFG)){
  const r=replay(o);
  const k=d=>(1000*r.deep[d]/r.n).toFixed(1);
  console.log(`  ${name.padEnd(31)} ${String(r.n).padStart(6)}  ${pct(r.w,r.n)}  ${k(3).padStart(6)}   ${k(4).padStart(6)}   ${k(5).padStart(6)}   ${k(6).padStart(6)}   ${r.maxS}`);
}
// breadth-conditional WR: is a wide same-dir boundary actually worse?
{ const by={};
  for(const s of sigs){ const b=Math.min(breadth.get(s.t+':'+s.dir),5); (by[b]=by[b]||[0,0])[1]++; if(s.win)by[b][0]++; }
  console.log('\n  WR by same-dir breadth (all signals):');
  Object.keys(by).sort().forEach(b=>console.log(`    breadth ${b}${b==5?'+':''}: ${pct(by[b][0],by[b][1])} (n=${by[b][1]})`));
}
