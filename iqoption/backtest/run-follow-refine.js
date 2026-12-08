// ROUND 2: refine run-follow (momentum persistence on Blitz OTC) — 2026-07-08
// Baseline from tournament: run3-follow @60s = 51.09% ±0.62 (IS 51.0 / OOS 51.4). Push it with gates:
//   body-conviction floors, trend alignment (MA10x20), run-N sweep incl run2, entry timing (next-open vs run-close),
//   adaptive per-asset follow/fade by TRAILING same-colour rate (regime-honest), asset subsets.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const BE = 53.5;
const ci = n => n ? 196*Math.sqrt(0.25/n) : 0;

const ASSETS = [];
for (const idS of Object.keys(bars)) {
  const id = Number(idS); if (!NAMES[id]) continue;
  const raw = bars[idS]; if (!raw || raw.length < 600) continue;
  const b10 = new Map(); for (const b of raw) b10.set(b[0], b);
  const minT0 = Math.ceil(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60 - 60;
  const M = [];
  for (let t = minT0; t <= minT1; t += 60) {
    const first = b10.get(t), last = b10.get(t+50); if (!first || !last) continue;
    let h=-Infinity,l=Infinity; for (let k=0;k<60;k+=10){const b=b10.get(t+k); if(b){h=Math.max(h,b[2]);l=Math.min(l,b[3]);}}
    M.push({ t, o:first[1], h, l, c:last[4] });
  }
  const pre = new Array(M.length+1).fill(0); for (let i=0;i<M.length;i++) pre[i+1]=pre[i]+M[i].c;
  const sma = (i,p) => i>=p-1 ? (pre[i+1]-pre[i+1-p])/p : null;
  // rolling median-ish body size (use mean of |body| over 30)
  const body30 = new Array(M.length).fill(null);
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const b=Math.abs(M[i].c-M[i].o); q.push(b); s+=b; if(q.length>30)s-=q.shift(); if(q.length===30)body30[i]=s/30; } }
  ASSETS.push({ id, raw, b10, M, sma, body30 });
}
function settle(A, ts, exp) { const b=A.b10.get(ts+exp); if(b) return b[1]; const p=A.b10.get(ts+exp-10); return p?p[4]:null; }

let tMin=Infinity,tMax=-Infinity;
for (const A of ASSETS){ tMin=Math.min(tMin,A.raw[0][0]); tMax=Math.max(tMax,A.raw[A.raw.length-1][0]); }
const SPLIT = tMin+(tMax-tMin)*0.7, days=(tMax-tMin)/86400;

// generic run-follow signal generator with gates
// opts: N, bodyFloor (x body30 avg, each run candle), trendAlign (run dir must match MA10>MA20), grow (bodies non-shrinking),
//       adaptive ('follow'|'fade' chosen per-asset from trailing same-colour rate over trailW minutes, follow if > hi, fade if < lo)
function runGated(A, o) {
  const out = [];
  // trailing same-colour rate ring
  let sc=[], scSame=0;
  for (let i = 1; i < A.M.length - 1; i++) {
    // update trailing autocorr with transition (i-1 -> i)
    const a=Math.sign(A.M[i-1].c-A.M[i-1].o), b=Math.sign(A.M[i].c-A.M[i].o);
    if (a && b) { const same = a===b?1:0; sc.push(same); scSame+=same; if(sc.length>(o.trailW||720)){scSame-=sc.shift();} }
    if (i < o.N) continue;
    let up=0,dn=0,ok=true;
    for (let k=i-o.N+1;k<=i;k++){ const m=A.M[k]; if(m.c>m.o)up++; else if(m.c<m.o)dn++;
      if (o.bodyFloor && A.body30[i]!=null && Math.abs(m.c-m.o) < o.bodyFloor*A.body30[i]) ok=false; }
    if (o.grow) for (let k=i-o.N+2;k<=i;k++) if (Math.abs(A.M[k].c-A.M[k].o) < Math.abs(A.M[k-1].c-A.M[k-1].o)*0.8) ok=false;
    if (!ok) continue;
    let runDir = null; if (up===o.N) runDir='H'; else if (dn===o.N) runDir='L';
    if (!runDir) continue;
    if (o.trendAlign) { const f=A.sma(i,10), s=A.sma(i,20); if(f==null||s==null) continue;
      if (runDir==='H' && !(f>s)) continue; if (runDir==='L' && !(f<s)) continue; }
    let dir = runDir; // follow
    if (o.adaptive) {
      if (sc.length < 240) continue; // need 4h of trailing data
      const rate = scSame/sc.length;
      if (rate >= o.hi) dir = runDir;                       // momentum regime -> follow
      else if (rate <= o.lo) dir = runDir==='H'?'L':'H';    // reversion regime -> fade
      else continue;                                        // neutral -> skip
    } else if (o.fade) dir = runDir==='H'?'L':'H';
    const nb = A.b10.get(A.M[i].t+60); if (!nb) continue;
    out.push({ t: nb[0], dir, px: nb[1] });
  }
  return out;
}

const CFGS = {
  'run2-follow':                 {N:2},
  'run3-follow (base)':          {N:3},
  'run3-follow body>=0.5':       {N:3, bodyFloor:0.5},
  'run3-follow body>=1.0':       {N:3, bodyFloor:1.0},
  'run2-follow body>=1.0':       {N:2, bodyFloor:1.0},
  'run3-follow trendAlign':      {N:3, trendAlign:true},
  'run3-follow body1+trend':     {N:3, bodyFloor:1.0, trendAlign:true},
  'run3-follow growing':         {N:3, grow:true},
  'adaptive run3 51/49 t12h':    {N:3, adaptive:true, hi:0.51, lo:0.49, trailW:720},
  'adaptive run3 52/48 t12h':    {N:3, adaptive:true, hi:0.52, lo:0.48, trailW:720},
  'adaptive run3 52/48 t4h':     {N:3, adaptive:true, hi:0.52, lo:0.48, trailW:240},
  'adaptive run2 52/48 t12h':    {N:2, adaptive:true, hi:0.52, lo:0.48, trailW:720},
};

const EXP = 60;
console.log(`\n===== RUN-FOLLOW REFINEMENT · ${ASSETS.length} assets · ${days.toFixed(1)}d · expiry ${EXP}s · BE ${BE}% =====\n`);
console.log('  config                          WR% ±CI      n     IS% (n)      OOS% (n)   sig/d/asset');
const detail = {};
for (const [name,o] of Object.entries(CFGS)) {
  const all=[]; const perAsset={};
  for (const A of ASSETS) {
    let busy=0;
    for (const s of runGated(A,o)) {
      if (s.t<busy) continue;
      const ex=settle(A,s.t,EXP); if(ex==null) continue; busy=s.t+EXP;
      if (ex===s.px) continue;
      const win = s.dir==='H' ? ex>s.px : ex<s.px;
      all.push({t:s.t,win}); (perAsset[A.id]=perAsset[A.id]||[]).push(win);
    }
  }
  if (!all.length) { console.log(`  ${name.padEnd(30)} 0 signals`); continue; }
  all.sort((a,b)=>a.t-b.t);
  const n=all.length,w=all.filter(x=>x.win).length,p=100*w/n;
  const is=all.filter(x=>x.t<SPLIT),oos=all.filter(x=>x.t>=SPLIT);
  const ip=is.length?100*is.filter(x=>x.win).length/is.length:0, op=oos.length?100*oos.filter(x=>x.win).length/oos.length:0;
  detail[name]={perAsset,p,n};
  const flag = p>=BE?' ★BE':(p>=51.5?' ◆':'');
  console.log(`  ${name.padEnd(30)} ${p.toFixed(2)}±${ci(n).toFixed(2)} ${String(n).padStart(6)}  ${ip.toFixed(1)} (${String(is.length).padStart(5)})  ${op.toFixed(1)} (${String(oos.length).padStart(5)})  ${(n/days/ASSETS.length).toFixed(1).padStart(7)}${flag}`);
}

// per-asset for base + best gated
for (const nm of ['run3-follow (base)','run2-follow','run3-follow body>=1.0','adaptive run3 52/48 t12h']) {
  const d=detail[nm]; if(!d) continue;
  console.log(`\n--- per-asset: ${nm} ---`);
  Object.entries(d.perAsset).map(([id,a])=>({name:NAMES[id],w:a.filter(Boolean).length,n:a.length}))
    .map(x=>({...x,p:100*x.w/x.n})).sort((a,b)=>b.p-a.p)
    .forEach(x=>console.log(`  ${x.name.padEnd(12)} ${x.p.toFixed(1)}% ±${ci(x.n).toFixed(1)} (n=${x.n})${x.p>=BE?' ★':x.p>=52?' ◆':''}`));
}
console.log('');
