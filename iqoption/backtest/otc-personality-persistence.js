// OTC PERSONALITY PERSISTENCE TEST — 2026-07-08
// Q: do per-asset momentum/reversion tendencies (1-min same-colour rate) PERSIST across weeks?
// If yes -> adaptive per-asset follow/fade keyed on trailing autocorr is walk-forward tradeable.
// Data: solid-candles.json (46 assets x 1-min x 15d). Split week1 Jun19-26 vs week2 Jun27-Jul4.
// Also: proper walk-forward — pick follow/fade per asset from trailing 3d rate, trade next day, roll.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const bars = D.bars;
const BE = 53.5;
const ci = n => n ? 196*Math.sqrt(0.25/n) : 0;
const MID = Date.parse('2026-06-27T00:00:00Z')/1000;

// per-asset transitions: [t, same(0/1)] for consecutive coloured candles
const TR = {};
for (const idS of Object.keys(bars)) {
  const M = bars[idS]||[]; if (M.length < 1000) continue;
  const a = [];
  for (let i = 1; i < M.length; i++) {
    if (M[i][0] !== M[i-1][0] + 60) continue;
    const s1 = Math.sign(M[i-1][4]-M[i-1][1]), s2 = Math.sign(M[i][4]-M[i][1]);
    if (!s1 || !s2) continue;
    a.push([M[i][0], s1===s2?1:0, s1, s2, i]);
  }
  TR[idS] = a;
}

// Part 1: week1 vs week2 same-colour rate, correlation
console.log('\n===== PART 1: per-asset same-colour rate, week1 (Jun19-26) vs week2 (Jun27-Jul4) =====\n');
const rows = [];
for (const [id, a] of Object.entries(TR)) {
  const w1 = a.filter(x=>x[0]<MID), w2 = a.filter(x=>x[0]>=MID);
  if (w1.length < 2000 || w2.length < 2000) continue;
  const r1 = w1.reduce((s,x)=>s+x[1],0)/w1.length, r2 = w2.reduce((s,x)=>s+x[1],0)/w2.length;
  rows.push({ id, r1: 100*r1, r2: 100*r2, n1: w1.length, n2: w2.length });
}
rows.sort((a,b)=>a.r1-b.r1);
console.log('  asset   week1%   week2%    n1/n2');
for (const r of rows) console.log(`  #${String(r.id).padEnd(6)} ${r.r1.toFixed(2).padStart(6)}  ${r.r2.toFixed(2).padStart(6)}   ${r.n1}/${r.n2}`);
// Pearson correlation
const mx = rows.reduce((s,r)=>s+r.r1,0)/rows.length, my = rows.reduce((s,r)=>s+r.r2,0)/rows.length;
let sxy=0,sxx=0,syy=0; for(const r of rows){ sxy+=(r.r1-mx)*(r.r2-my); sxx+=(r.r1-mx)**2; syy+=(r.r2-my)**2; }
const corr = sxy/Math.sqrt(sxx*syy);
console.log(`\n  Pearson r(week1, week2) = ${corr.toFixed(3)}  (n=${rows.length} assets)`);
console.log(`  spread week1: ${Math.min(...rows.map(r=>r.r1)).toFixed(1)}-${Math.max(...rows.map(r=>r.r1)).toFixed(1)}  week2: ${Math.min(...rows.map(r=>r.r2)).toFixed(1)}-${Math.max(...rows.map(r=>r.r2)).toFixed(1)}`);

// Part 2: walk-forward — trailing 3d same-colour rate -> next-day colour-follow (rate>50+m) or colour-fade (rate<50-m)
// trade = single-candle colour follow/fade: prev candle colour -> bet next candle same/opposite. Settle open->close next candle.
console.log('\n===== PART 2: walk-forward per-asset follow/fade (trailing 3d, margin sweep) =====\n');
for (const margin of [0.5, 1.0, 1.5]) {
  let w=0,n=0, byDay={};
  for (const [id, a] of Object.entries(TR)) {
    if (a.length < 5000) continue;
    let lo=0, sum=0, hi=0;
    for (let i=0;i<a.length;i++) {
      const t=a[i][0];
      while (hi<i) { sum+=a[hi][1]; hi++; }
      while (lo<hi && a[lo][0]<t-3*86400) { sum-=a[lo][1]; lo++; }
      const cnt=hi-lo; if (cnt<1500) continue;
      const rate=100*sum/cnt;
      let bet=null;
      if (rate>50+margin) bet='same'; else if (rate<50-margin) bet='opp';
      if (!bet) continue;
      const hit = bet==='same' ? a[i][1]===1 : a[i][1]===0;
      n++; if (hit) w++;
      const day = Math.floor(t/86400); (byDay[day]=byDay[day]||[0,0])[1]++; if(hit) byDay[day][0]++;
    }
  }
  const p = n?100*w/n:0;
  console.log(`  margin ±${margin}: WR ${p.toFixed(2)}% ±${ci(n).toFixed(2)} (n=${n})${p>=BE?' ★BE':p>=52?' ◆':''}`);
}
console.log('');
