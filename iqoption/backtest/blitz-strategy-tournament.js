// BLITZ STRATEGY TOURNAMENT (2026-07-08, goal: find a better blitz strategy)
// Data: logs/solid-candles-10s.json — 10 OTC assets × ~7d of 10s bars [t,o,h,l,c].
// All candidates settle at entry+EXPIRY using the OPEN of the 10s bar at that ts (closest to true expiry tick).
// Equal (settle==entry) counted separately, excluded from WR (blitz refunds equals).
// IS/OOS split at 70% of the time range. BE 53.5% @ 87% payout.
// Also: global one-position-at-a-time replay per strategy -> loss-streak distribution (L6 survival is the real bar).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const BE = 53.5;
const ci = n => n ? 196*Math.sqrt(0.25/n) : 0;

// ---------- per-asset precompute ----------
const ASSETS = [];
for (const idS of Object.keys(bars)) {
  const id = Number(idS); if (!NAMES[id]) continue;
  const raw = bars[idS]; if (!raw || raw.length < 600) continue;
  const b10 = new Map(); for (const b of raw) b10.set(b[0], b);
  // 1-min candles from 10s bars (complete minutes only: need bar at t and t+50)
  const minT0 = Math.ceil(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60 - 60;
  const M = []; // {t,o,h,l,c}
  for (let t = minT0; t <= minT1; t += 60) {
    const first = b10.get(t), last = b10.get(t+50); if (!first || !last) continue;
    let h = -Infinity, l = Infinity;
    for (let k = 0; k < 60; k += 10) { const b = b10.get(t+k); if (b) { h = Math.max(h, b[2]); l = Math.min(l, b[3]); } }
    M.push({ t, o: first[1], h, l, c: last[4] });
  }
  const mIdx = new Map(); M.forEach((m,i)=>mIdx.set(m.t,i));
  // prefix sums for SMA
  const pre = new Array(M.length+1).fill(0); for (let i=0;i<M.length;i++) pre[i+1]=pre[i]+M[i].c;
  const sma = (i,p) => (i>=p-1 && mIdx.get(M[i].t)!=null) ? (pre[i+1]-pre[i+1-p])/p : null;
  // rolling stdev of closes (window 20) + avg 1-min range (window 30)
  const sd20 = new Array(M.length).fill(null), rng30 = new Array(M.length).fill(null);
  for (let i=19;i<M.length;i++){ const mu=(pre[i+1]-pre[i-19])/20; let s=0; for(let k=i-19;k<=i;k++){const d=M[k].c-mu;s+=d*d;} sd20[i]=Math.sqrt(s/20); }
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const r=M[i].h-M[i].l; q.push(r); s+=r; if(q.length>30)s-=q.shift(); if(q.length===30)rng30[i]=s/30; } }
  // RSI(14) on 1-min closes (Wilder)
  const rsi14 = new Array(M.length).fill(null);
  { let ag=0,al=0; for(let i=1;i<M.length;i++){ const ch=M[i].c-M[i-1].c, g=Math.max(ch,0), l2=Math.max(-ch,0);
      if(i<=14){ ag+=g; al+=l2; if(i===14){ ag/=14; al/=14; rsi14[i]= al===0?100:100-100/(1+ag/al);} }
      else { ag=(ag*13+g)/14; al=(al*13+l2)/14; rsi14[i]= al===0?100:100-100/(1+ag/al); } } }
  ASSETS.push({ id, raw, b10, M, mIdx, sma, sd20, rng30, rsi14 });
}

// settle: open of the 10s bar at ts+exp (fallback: close of bar at ts+exp-10)
function settle(A, ts, exp) {
  const b = A.b10.get(ts+exp); if (b) return b[1];
  const p = A.b10.get(ts+exp-10); return p ? p[4] : null;
}
function judge(dir, entryPx, exitPx) {
  if (exitPx == null) return null;
  if (exitPx === entryPx) return 'EQ';
  return (dir === 'H' ? exitPx > entryPx : exitPx < entryPx) ? 1 : 0;
}

// ---------- strategy registry ----------
// each strategy: for one asset, emit signals [{t, dir, px}] (entry price px at time t). Busy handled by collector.
const STRATS = {};
const add = (name, fn) => STRATS[name] = fn;

// current live baseline: MA10x20 pullback touch (with fade-candle gate like live bot) + its reverse
function mapb(A, reverse, fast=10, slow=20) {
  const out = []; let prevPx = null;
  for (const b of A.raw) {
    const ts = b[0], px = b[4];
    const li = A.mIdx.get(Math.floor(ts/60)*60 - 60);
    if (li == null || li < slow) { prevPx = px; continue; }
    const maF = A.sma(li, fast), maS = A.sma(li, slow);
    if (maF == null || maS == null) { prevPx = px; continue; }
    // fade candle: forming minute must move against trend (live-bot gate)
    const mo = A.b10.get(Math.floor(ts/60)*60); const formOpen = mo ? mo[1] : null;
    if (prevPx != null && formOpen != null) {
      if (maF > maS && prevPx > maF && px <= maF && px < formOpen) out.push({ t: ts, dir: reverse?'L':'H', px });
      else if (maF < maS && prevPx < maF && px >= maF && px > formOpen) out.push({ t: ts, dir: reverse?'H':'L', px });
    }
    prevPx = px;
  }
  return out;
}
add('mapb10x20 (live fwd)', A => mapb(A,false));
add('mapb10x20 REVERSE (live now)', A => mapb(A,true));

// run-fade / run-follow: N consecutive same-colour closed 1-min candles -> enter at next minute open
function runSig(A, N, fade) {
  const out = [];
  for (let i = N; i < A.M.length - 1; i++) {
    let up = 0, dn = 0;
    for (let k = i-N+1; k <= i; k++) { const m=A.M[k]; if (m.c>m.o) up++; else if (m.c<m.o) dn++; }
    let dir = null;
    if (up === N) dir = fade ? 'L' : 'H'; else if (dn === N) dir = fade ? 'H' : 'L';
    if (dir) { const nb = A.b10.get(A.M[i].t + 60); if (nb) out.push({ t: nb[0], dir, px: nb[1] }); }
  }
  return out;
}
for (const N of [3,4,5]) { add(`run${N}-fade`, A=>runSig(A,N,true)); add(`run${N}-follow`, A=>runSig(A,N,false)); }

// z-score stretch fade: live px deviates from SMA20 by > k*sd20 -> revert. anytime, one shot per stretch (re-arm at mean)
function zFade(A, k) {
  const out = []; let armed = true;
  for (const b of A.raw) {
    const ts = b[0], px = b[4];
    const li = A.mIdx.get(Math.floor(ts/60)*60 - 60);
    if (li == null || li < 20 || A.sd20[li] == null) continue;
    const mu = A.sma(li,20), sd = A.sd20[li]; if (mu==null || !sd) continue;
    const z = (px - mu) / sd;
    if (Math.abs(z) < 0.3) armed = true;
    else if (armed && z >= k) { out.push({ t: ts, dir: 'L', px }); armed = false; }
    else if (armed && z <= -k) { out.push({ t: ts, dir: 'H', px }); armed = false; }
  }
  return out;
}
for (const k of [1.5, 2, 2.5]) add(`zfade k=${k}`, A=>zFade(A,k));

// 10s spike fade: 10s bar range > 3x avg(30 1-min rng)/6 AND directional -> reverse at bar close
function spikeFade(A, mult) {
  const out = [];
  for (let j = 1; j < A.raw.length; j++) {
    const b = A.raw[j], ts = b[0];
    const li = A.mIdx.get(Math.floor(ts/60)*60 - 60);
    if (li == null || A.rng30[li] == null) continue;
    const avg10 = A.rng30[li] / 6, rng = b[2]-b[3], body = b[4]-b[1];
    if (rng > mult*avg10 && Math.abs(body) > 0.6*rng)
      out.push({ t: ts, dir: body > 0 ? 'L' : 'H', px: b[4] });
  }
  return out;
}
for (const m of [3,4]) add(`spike${m}x-fade`, A=>spikeFade(A,m));

// intra-minute momentum: at 30s into minute, move from minute open > frac*avg 1-min range -> follow (and fade variant)
function intraMin(A, frac, fade) {
  const out = [];
  for (const m of A.M) {
    const li = A.mIdx.get(m.t) - 1; if (li < 30 || A.rng30[li] == null) continue;
    const b30 = A.b10.get(m.t + 30); if (!b30) continue;
    const mv = b30[1] - m.o;
    if (Math.abs(mv) > frac * A.rng30[li]) {
      let dir = mv > 0 ? 'H' : 'L'; if (fade) dir = dir==='H'?'L':'H';
      out.push({ t: m.t+30, dir, px: b30[1] });
    }
  }
  return out;
}
for (const f of [0.5, 0.8]) { add(`intra30s${f} follow`, A=>intraMin(A,f,false)); add(`intra30s${f} fade`, A=>intraMin(A,f,true)); }

// RSI(14) extremes fade at minute close
function rsiX(A, lo, hi) {
  const out = [];
  for (let i = 15; i < A.M.length-1; i++) {
    const r = A.rsi14[i]; if (r == null) continue;
    let dir = null; if (r <= lo) dir = 'H'; else if (r >= hi) dir = 'L';
    if (dir) { const nb = A.b10.get(A.M[i].t+60); if (nb) out.push({ t: nb[0], dir, px: nb[1] }); }
  }
  return out;
}
add('rsi14 <25/>75 fade', A=>rsiX(A,25,75));
add('rsi14 <30/>70 fade', A=>rsiX(A,30,70));

// ---------- run tournament ----------
const EXPIRIES = [60, 120];
let tMin = Infinity, tMax = -Infinity;
for (const A of ASSETS) { tMin = Math.min(tMin, A.raw[0][0]); tMax = Math.max(tMax, A.raw[A.raw.length-1][0]); }
const SPLIT = tMin + (tMax - tMin) * 0.7;
const days = (tMax - tMin) / 86400;

console.log(`\n===== BLITZ STRATEGY TOURNAMENT · ${ASSETS.length} OTC assets · ${days.toFixed(1)}d of 10s data · BE ${BE}% @87% =====`);
console.log(`IS = first 70%, OOS = last 30% · settle = open of 10s bar at entry+expiry · equals excluded\n`);

const results = [];
for (const exp of EXPIRIES) {
  for (const [name, fn] of Object.entries(STRATS)) {
    // per-asset with busy-until-settle, then merge
    const all = [];
    const perAsset = {};
    for (const A of ASSETS) {
      let busy = 0;
      for (const s of fn(A)) {
        if (s.t < busy) continue;
        const ex = settle(A, s.t, exp); const j = judge(s.dir, s.px, ex);
        if (j === null) continue;
        busy = s.t + exp;
        if (j === 'EQ') continue;
        all.push({ t: s.t, win: j === 1, id: A.id });
        (perAsset[A.id] = perAsset[A.id] || []).push(j === 1);
      }
    }
    if (!all.length) continue;
    all.sort((a,b)=>a.t-b.t);
    const n = all.length, w = all.filter(x=>x.win).length, p = 100*w/n;
    const is = all.filter(x=>x.t<SPLIT), oos = all.filter(x=>x.t>=SPLIT);
    const ip = is.length?100*is.filter(x=>x.win).length/is.length:0;
    const op = oos.length?100*oos.filter(x=>x.win).length/oos.length:0;
    // global one-position replay -> loss streak stats
    let busyG = 0, streak = 0, maxStreak = 0, n6 = 0, gn = 0;
    for (const x of all) { if (x.t < busyG) continue; busyG = x.t + exp; gn++;
      if (x.win) streak = 0; else { streak++; maxStreak = Math.max(maxStreak, streak); if (streak === 6) n6++; } }
    results.push({ exp, name, n, p, ip, op, ci: ci(n), perDay: n/days/ASSETS.length, gn, maxStreak, n6, perAsset,
      oosN: oos.length, isN: is.length });
  }
}

for (const exp of EXPIRIES) {
  console.log(`--- expiry ${exp}s ---`);
  console.log('  strategy                        WR% ±CI      n     IS% (n)      OOS% (n)    sig/d/asset  maxLS  6LS#');
  results.filter(r=>r.exp===exp).sort((a,b)=>b.p-a.p).forEach(r=>{
    const flag = r.p>=BE ? ' ★BE' : (r.p>=52 ? ' ~' : '');
    console.log(`  ${r.name.padEnd(30)} ${r.p.toFixed(2)}±${r.ci.toFixed(2)} ${String(r.n).padStart(6)}  ${r.ip.toFixed(1)} (${String(r.isN).padStart(5)})  ${r.op.toFixed(1)} (${String(r.oosN).padStart(5)})  ${r.perDay.toFixed(1).padStart(8)}   ${String(r.maxStreak).padStart(3)}   ${String(r.n6).padStart(3)}${flag}`);
  });
  console.log('');
}

// per-asset detail for anything with overall WR >= 52 and n >= 300
const hot = results.filter(r=>r.p>=52 && r.n>=300);
for (const r of hot) {
  console.log(`--- per-asset: ${r.name} @${r.exp}s ---`);
  Object.entries(r.perAsset).map(([id,a])=>({name:NAMES[id],w:a.filter(Boolean).length,n:a.length}))
    .filter(x=>x.n>=30).map(x=>({...x,p:100*x.w/x.n})).sort((a,b)=>b.p-a.p)
    .forEach(x=>console.log(`  ${x.name.padEnd(12)} ${x.p.toFixed(1)}% ±${ci(x.n).toFixed(1)} (n=${x.n})${x.p>=BE?' ★':''}`));
  console.log('');
}

// diagnostic: 1-min candle colour autocorrelation per asset (does colour t predict t+1?)
console.log('--- diagnostic: P(next candle same colour) per asset (1-min) ---');
for (const A of ASSETS) {
  let same = 0, tot = 0;
  for (let i = 1; i < A.M.length; i++) {
    const a = Math.sign(A.M[i-1].c - A.M[i-1].o), b = Math.sign(A.M[i].c - A.M[i].o);
    if (!a || !b) continue; tot++; if (a === b) same++;
  }
  console.log(`  ${(NAMES[A.id]||A.id).toString().padEnd(12)} ${(100*same/tot).toFixed(2)}% (n=${tot})`);
}
console.log('');
