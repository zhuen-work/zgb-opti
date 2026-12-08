// CHALLENGER STRATEGY SCAN (2026-07-13, goal: find 2 bots on ANOTHER strategy/indicator to beat #1 seq0+MACD-gate).
// Same harness as blitz-strategy-tournament.js: logs/solid-candles-10s.json, settle at open of 10s bar at entry+60s,
// equals excluded, IS/OOS 70/30, global one-position replay for loss-streak stats. BE 53.5% @87%.
// Families NOT covered by the 2026-07-08 tournament: MACD-as-entry, EMA cross, wick/pin-bar reversal,
// Heiken-Ashi streaks, BB-midline reversion, MACD+run combo.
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
    let h = -Infinity, l = Infinity;
    for (let k = 0; k < 60; k += 10) { const b = b10.get(t+k); if (b) { h = Math.max(h, b[2]); l = Math.min(l, b[3]); } }
    M.push({ t, o: first[1], h, l, c: last[4] });
  }
  const mIdx = new Map(); M.forEach((m,i)=>mIdx.set(m.t,i));
  // EMA series on 1-min closes
  const emaS = (p) => { const k=2/(p+1); const o=new Array(M.length); let e=M[0].c; for(let i=0;i<M.length;i++){ e=i?M[i].c*k+e*(1-k):M[0].c; o[i]=e; } return o; };
  const e5 = emaS(5), e12 = emaS(12), e20 = emaS(20), e26 = emaS(26);
  // MACD hist series (12,26,9)
  const macdLine = M.map((_,i)=>e12[i]-e26[i]);
  const sig9 = (()=>{ const k=2/10; const o=new Array(M.length); let e=macdLine[0]; for(let i=0;i<M.length;i++){ e=i?macdLine[i]*k+e*(1-k):macdLine[0]; o[i]=e; } return o; })();
  const hist = M.map((_,i)=>macdLine[i]-sig9[i]);
  // SMA20 + sd20 for BB
  const pre = new Array(M.length+1).fill(0); for (let i=0;i<M.length;i++) pre[i+1]=pre[i]+M[i].c;
  const sma20 = i => i>=19 ? (pre[i+1]-pre[i-19])/20 : null;
  const sd20 = new Array(M.length).fill(null);
  for (let i=19;i<M.length;i++){ const mu=sma20(i); let s=0; for(let k=i-19;k<=i;k++){const d=M[k].c-mu;s+=d*d;} sd20[i]=Math.sqrt(s/20); }
  // Heiken-Ashi series
  const HA = new Array(M.length);
  for (let i=0;i<M.length;i++){ const m=M[i]; const hc=(m.o+m.h+m.l+m.c)/4; const ho=i? (HA[i-1].o+HA[i-1].c)/2 : (m.o+m.c)/2; HA[i]={o:ho,c:hc}; }
  // avg body(30)
  const body30 = new Array(M.length).fill(null);
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const b=Math.abs(M[i].c-M[i].o); q.push(b); s+=b; if(q.length>30)s-=q.shift(); if(q.length===30)body30[i]=s/30; } }
  ASSETS.push({ id, raw, b10, M, mIdx, e5, e20, hist, sma20, sd20, HA, body30 });
}

function settle(A, ts, exp) { const b = A.b10.get(ts+exp); if (b) return b[1]; const p = A.b10.get(ts+exp-10); return p ? p[4] : null; }
function judge(dir, entryPx, exitPx) { if (exitPx == null) return null; if (exitPx === entryPx) return 'EQ'; return (dir === 'H' ? exitPx > entryPx : exitPx < entryPx) ? 1 : 0; }
const STRATS = {}; const add = (n,f)=>STRATS[n]=f;
// helper: enter at next minute open after closed-candle signal at index i
const nextOpen = (A,i) => { const nb = A.b10.get(A.M[i].t+60); return nb ? { t: nb[0], px: nb[1] } : null; };

// 1) MACD hist FLIP as entry: hist crosses 0 on closed candle -> enter in the flip direction next minute
add('macd-hist-flip follow', A => { const out=[];
  for (let i=36;i<A.M.length-1;i++){ const h0=A.hist[i-1],h1=A.hist[i]; if(h0==null||h1==null) continue;
    let dir=null; if(h0<=0&&h1>0)dir='H'; else if(h0>=0&&h1<0)dir='L';
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; });
add('macd-hist-flip fade', A => { const out=[];
  for (let i=36;i<A.M.length-1;i++){ const h0=A.hist[i-1],h1=A.hist[i]; if(h0==null||h1==null) continue;
    let dir=null; if(h0<=0&&h1>0)dir='L'; else if(h0>=0&&h1<0)dir='H';
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; });
// 2) MACD hist ACCEL: hist same sign AND |hist| rising for 2 candles -> momentum follow
add('macd-accel follow', A => { const out=[];
  for (let i=37;i<A.M.length-1;i++){ const a=A.hist[i-2],b=A.hist[i-1],c=A.hist[i]; if(a==null) continue;
    let dir=null; if(c>0&&c>b&&b>a)dir='H'; else if(c<0&&c<b&&b<a)dir='L';
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; });
// 3) EMA5x20 cross: fresh cross on closed candle -> follow next minute
add('ema5x20-cross follow', A => { const out=[];
  for (let i=21;i<A.M.length-1;i++){ const p=A.e5[i-1]-A.e20[i-1], c=A.e5[i]-A.e20[i];
    let dir=null; if(p<=0&&c>0)dir='H'; else if(p>=0&&c<0)dir='L';
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; });
// 4) WICK-PIN reversal: closed candle with wick >= 2x body on one side + body small -> fade the wick side
function pin(A, wickMult, fade) { const out=[];
  for (let i=31;i<A.M.length-1;i++){ const m=A.M[i]; const body=Math.abs(m.c-m.o); const ab=A.body30[i]; if(ab==null||!ab) continue;
    const upW = m.h - Math.max(m.o,m.c), dnW = Math.min(m.o,m.c) - m.l;
    let dir=null;
    if (upW >= wickMult*Math.max(body,ab*0.3) && upW > 2*dnW) dir = fade?'L':'H';       // long upper wick -> sellers rejected top
    else if (dnW >= wickMult*Math.max(body,ab*0.3) && dnW > 2*upW) dir = fade?'H':'L';  // long lower wick -> buyers rejected bottom
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; }
add('pin2x fade (wick reject)', A=>pin(A,2,true));
add('pin2x follow', A=>pin(A,2,false));
add('pin3x fade (strict)', A=>pin(A,3,true));
// 5) HEIKEN-ASHI streak-3: 3 same-colour HA candles (smoothed trend) -> follow
function haStreak(A, N, fade) { const out=[];
  for (let i=N;i<A.M.length-1;i++){ let up=0,dn=0;
    for(let k=i-N+1;k<=i;k++){ const h=A.HA[k]; if(h.c>h.o)up++; else if(h.c<h.o)dn++; }
    let dir=null; if(up===N)dir=fade?'L':'H'; else if(dn===N)dir=fade?'H':'L';
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; }
add('ha-streak3 follow', A=>haStreak(A,3,false));
add('ha-streak4 follow', A=>haStreak(A,4,false));
add('ha-streak3 fade', A=>haStreak(A,3,true));
// 6) BB midline reversion: close crosses back over SMA20 after being >1sd away -> continue toward mean...
//    i.e. price re-crosses mid after a band tag: momentum through the mean (follow the recross)
add('bb-mid-recross follow', A => { const out=[]; let stretched=0; // -1 below, +1 above
  for (let i=20;i<A.M.length-1;i++){ const mu=A.sma20(i), sd=A.sd20[i]; if(mu==null||!sd) continue; const c=A.M[i].c;
    if (c > mu+sd) stretched = 1; else if (c < mu-sd) stretched = -1;
    let dir=null;
    if (stretched===1 && c < mu) { dir='L'; stretched=0; }        // came from above, crossed mid -> momentum down
    else if (stretched===-1 && c > mu) { dir='H'; stretched=0; }  // came from below, crossed mid -> momentum up
    if(dir){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; });
// 7) COMBO: run3 + MACD agreement (what #1 does live) as the reference bar on this dataset
add('REF run3-follow+macd', A => { const out=[];
  for (let i=3;i<A.M.length-1;i++){ let up=0,dn=0;
    for(let k=i-2;k<=i;k++){ const m=A.M[k]; if(m.c>m.o)up++; else if(m.c<m.o)dn++; }
    let dir=null; if(up===3)dir='H'; else if(dn===3)dir='L';
    if(dir && A.hist[i]!=null && ((dir==='H'&&A.hist[i]>0)||(dir==='L'&&A.hist[i]<0))){ const e=nextOpen(A,i); if(e) out.push({t:e.t,dir,px:e.px}); } }
  return out; });

// ---------- run ----------
const EXP = 60;
let tMin=Infinity,tMax=-Infinity; for (const A of ASSETS){ tMin=Math.min(tMin,A.raw[0][0]); tMax=Math.max(tMax,A.raw[A.raw.length-1][0]); }
const SPLIT = tMin+(tMax-tMin)*0.7, days=(tMax-tMin)/86400;
console.log(`\n===== CHALLENGER SCAN · ${ASSETS.length} assets · ${days.toFixed(1)}d · 60s expiry · BE ${BE}% =====`);
console.log(`bar to beat: run3-follow 51.09% (n=24850) · #1 live: 52.6% (n=76)\n`);
console.log('  strategy                        WR% ±CI      n     IS%  (n)      OOS% (n)     sig/d/a  maxLS');
const rows=[];
for (const [name, fn] of Object.entries(STRATS)) {
  const all=[];
  for (const A of ASSETS){ let busy=0;
    for (const s of fn(A)){ if(s.t<busy) continue; const ex=settle(A,s.t,EXP); const j=judge(s.dir,s.px,ex); if(j===null) continue;
      busy=s.t+EXP; if(j==='EQ') continue; all.push({t:s.t,win:j===1}); } }
  if(!all.length){ console.log(`  ${name.padEnd(30)} (no signals)`); continue; }
  all.sort((a,b)=>a.t-b.t);
  const n=all.length,w=all.filter(x=>x.win).length,p=100*w/n;
  const is=all.filter(x=>x.t<SPLIT),oos=all.filter(x=>x.t>=SPLIT);
  const ip=is.length?100*is.filter(x=>x.win).length/is.length:0, op=oos.length?100*oos.filter(x=>x.win).length/oos.length:0;
  let busyG=0,streak=0,maxLS=0; for(const x of all){ if(x.t<busyG)continue; busyG=x.t+EXP; if(x.win)streak=0; else {streak++; maxLS=Math.max(maxLS,streak);} }
  rows.push({name,n,p,ip,op,isN:is.length,oosN:oos.length,maxLS,spd:n/days/ASSETS.length});
}
rows.sort((a,b)=>b.p-a.p);
for (const r of rows) console.log(`  ${r.name.padEnd(30)} ${r.p.toFixed(2)}±${ci(r.n).toFixed(2)}  ${String(r.n).padStart(6)}  ${r.ip.toFixed(1)} (${String(r.isN).padStart(5)})  ${r.op.toFixed(1)} (${String(r.oosN).padStart(5)})  ${r.spd.toFixed(1).padStart(7)}  ${String(r.maxLS).padStart(4)}`);
