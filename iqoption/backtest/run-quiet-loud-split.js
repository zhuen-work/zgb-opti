// ROUND 3: quiet-run FOLLOW vs loud-run FADE split — 2026-07-08
// R2 found: run3-follow overall 51.1%, but big-body(>=1.0x avg) runs followed = 47.8% -> faded = 52.2% (IS/OOS consistent).
// Hypothesis: quiet runs = drift/momentum (follow), loud runs = exhaustion (fade). Sweep both sides + wick gate + expiry.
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
  const body30 = new Array(M.length).fill(null);
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const b=Math.abs(M[i].c-M[i].o); q.push(b); s+=b; if(q.length>30)s-=q.shift(); if(q.length===30)body30[i]=s/30; } }
  ASSETS.push({ id, raw, b10, M, sma, body30 });
}
function settle(A, ts, exp) { const b=A.b10.get(ts+exp); if(b) return b[1]; const p=A.b10.get(ts+exp-10); return p?p[4]:null; }
let tMin=Infinity,tMax=-Infinity;
for (const A of ASSETS){ tMin=Math.min(tMin,A.raw[0][0]); tMax=Math.max(tMax,A.raw[A.raw.length-1][0]); }
const SPLIT = tMin+(tMax-tMin)*0.7, days=(tMax-tMin)/86400;

// signal gen. mode 'followQuiet': all run bodies <= cap*avg -> follow. mode 'fadeLoud': all bodies >= floor*avg -> fade.
// wickGate (fadeLoud only): last candle's wick beyond close in run direction >= wickFrac * its body (rejection).
// trendAlign (followQuiet only): run dir matches MA10 vs MA20.
function gen(A, o) {
  const out = [];
  for (let i = o.N; i < A.M.length - 1; i++) {
    if (A.body30[i] == null) continue;
    let up=0,dn=0;
    for (let k=i-o.N+1;k<=i;k++){ const m=A.M[k]; if(m.c>m.o)up++; else if(m.c<m.o)dn++; }
    let runDir=null; if(up===o.N)runDir='H'; else if(dn===o.N)runDir='L';
    if (!runDir) continue;
    let ok = true;
    for (let k=i-o.N+1;k<=i;k++){ const bd=Math.abs(A.M[k].c-A.M[k].o)/A.body30[i];
      if (o.cap!=null && bd > o.cap) ok=false;
      if (o.floor!=null && bd < o.floor) ok=false; }
    if (!ok) continue;
    if (o.trendAlign){ const f=A.sma(i,10),s=A.sma(i,20); if(f==null||s==null)continue;
      if(runDir==='H'&&!(f>s))continue; if(runDir==='L'&&!(f<s))continue; }
    if (o.wickFrac!=null){ const m=A.M[i]; const body=Math.abs(m.c-m.o)||1e-12;
      const wick = runDir==='H' ? (m.h-Math.max(m.o,m.c)) : (Math.min(m.o,m.c)-m.l);
      if (wick < o.wickFrac*body) continue; }
    const dir = o.fade ? (runDir==='H'?'L':'H') : runDir;
    const nb = A.b10.get(A.M[i].t+60); if (!nb) continue;
    out.push({ t: nb[0], dir, px: nb[1] });
  }
  return out;
}

const CFGS = {
  // quiet-follow side
  'Q-follow N3 cap0.5':          {N:3, cap:0.5},
  'Q-follow N3 cap0.75':         {N:3, cap:0.75},
  'Q-follow N3 cap1.0':          {N:3, cap:1.0},
  'Q-follow N3 cap0.75+trend':   {N:3, cap:0.75, trendAlign:true},
  'Q-follow N2 cap0.5':          {N:2, cap:0.5},
  // loud-fade side
  'L-fade N3 floor0.8':          {N:3, floor:0.8, fade:true},
  'L-fade N3 floor1.0':          {N:3, floor:1.0, fade:true},
  'L-fade N3 floor1.25':         {N:3, floor:1.25, fade:true},
  'L-fade N2 floor1.0':          {N:2, floor:1.0, fade:true},
  'L-fade N2 floor1.25':         {N:2, floor:1.25, fade:true},
  'L-fade N2 floor1.5':          {N:2, floor:1.5, fade:true},
  'L-fade N4 floor0.8':          {N:4, floor:0.8, fade:true},
  'L-fade N3 floor1.0 wick0.3':  {N:3, floor:1.0, fade:true, wickFrac:0.3},
  'L-fade N2 floor1.25 wick0.3': {N:2, floor:1.25, fade:true, wickFrac:0.3},
};

const detail = {};
for (const EXP of [60, 120]) {
  console.log(`\n===== QUIET-FOLLOW vs LOUD-FADE · expiry ${EXP}s · ${days.toFixed(1)}d · BE ${BE}% =====`);
  console.log('  config                          WR% ±CI      n     IS% (n)      OOS% (n)   sig/d/asset');
  for (const [name,o] of Object.entries(CFGS)) {
    const all=[]; const perAsset={};
    for (const A of ASSETS) {
      let busy=0;
      for (const s of gen(A,o)) {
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
    detail[`${name}@${EXP}`]={perAsset};
    const flag = p>=BE?' ★BE':(p>=52?' ◆':'');
    console.log(`  ${name.padEnd(30)} ${p.toFixed(2)}±${ci(n).toFixed(2)} ${String(n).padStart(6)}  ${ip.toFixed(1)} (${String(is.length).padStart(5)})  ${op.toFixed(1)} (${String(oos.length).padStart(5)})  ${(n/days/ASSETS.length).toFixed(1).padStart(7)}${flag}`);
  }
}

for (const key of ['L-fade N3 floor1.0@60','L-fade N2 floor1.25@60','L-fade N3 floor1.0@120']) {
  const d=detail[key]; if(!d) continue;
  console.log(`\n--- per-asset: ${key} ---`);
  Object.entries(d.perAsset).map(([id,a])=>({name:NAMES[id],w:a.filter(Boolean).length,n:a.length}))
    .map(x=>({...x,p:100*x.w/x.n})).sort((a,b)=>b.p-a.p)
    .forEach(x=>console.log(`  ${x.name.padEnd(12)} ${x.p.toFixed(1)}% ±${ci(x.n).toFixed(1)} (n=${x.n})${x.p>=BE?' ★':x.p>=52?' ◆':''}`));
}
console.log('');
