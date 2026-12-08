// Verify day-1 live anomalies against the 7d 10s cache (2026-07-08):
//  (1) is run3-follow WR worse when the entry comes <90s after a settled LOSS? (live: rung1 = 2/13, <90s gap = 41%)
//  (2) per-asset same-colour rates -> follow-roster blocklist justification (live: HYPE 0/4)
//  (3) does WR differ on extending runs (4th+ candle re-fire) vs fresh 3-runs? (live: LUNA win-press 8/11)
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7'};
const pct=(w,n)=>n?(100*w/n).toFixed(2)+'%':'-';
const ci=n=>n?(196*Math.sqrt(.25/n)).toFixed(2):'-';

// build per-asset signals (same rule as live: 3 same-colour closed 1-min candles -> enter next open, 60s)
const allSigs=[];
for (const idS of Object.keys(bars)) {
  const id=Number(idS); if(!NAMES[id]) continue;
  const raw=bars[idS]; const b10=new Map(); for(const b of raw) b10.set(b[0],b);
  const minT0=Math.ceil(raw[0][0]/60)*60, minT1=Math.floor(raw[raw.length-1][0]/60)*60-60;
  const M=[];
  for(let t=minT0;t<=minT1;t+=60){ const f=b10.get(t),l=b10.get(t+50); if(f&&l) M.push({t,o:f[1],c:l[4]}); }
  for(let i=3;i<M.length-1;i++){
    if(M[i+1].t!==M[i].t+60) continue;
    let col=null,run=0;
    for(let k=i;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c) break; if(col==null)col=c; if(c!==col)break; run++; }
    if(run<3) continue;
    const e=M[i+1]; if(e.c===e.o) continue;
    const dir=col>0?1:-1;
    const win=dir>0?e.c>e.o:e.c<e.o;
    allSigs.push({id,t:e.t,win,run});
  }
}
// GLOBAL one-position-at-a-time replay (like live: one trade at a time across the roster)
allSigs.sort((a,b)=>a.t-b.t);
let busy=0; const exec=[];
for(const s of allSigs){ if(s.t<busy) continue; busy=s.t+60; exec.push(s); }
console.log(`\n===== CONDITIONAL CHECKS on 7d cache · global replay ${exec.length} trades =====\n`);
// (1) by gap since previous settle + prev result
{ let b=[0,0],m=[0,0],f=[0,0],pw=[0,0],pl=[0,0];
  for(let i=1;i<exec.length;i++){ const gap=exec[i].t-(exec[i-1].t+60);
    const tgt=gap<90?b:gap<300?m:f; tgt[1]++; if(exec[i].win)tgt[0]++;
    const pr=exec[i-1].win?pw:pl; pr[1]++; if(exec[i].win)pr[0]++; }
  console.log('(1) by gap since previous settle:');
  console.log(`    <90s:    ${pct(b[0],b[1])} ±${ci(b[1])} (${b[0]}/${b[1]})`);
  console.log(`    90-300s: ${pct(m[0],m[1])} ±${ci(m[1])} (${m[0]}/${m[1]})`);
  console.log(`    >300s:   ${pct(f[0],f[1])} ±${ci(f[1])} (${f[0]}/${f[1]})`);
  console.log(`    P(W|prev W): ${pct(pw[0],pw[1])} (${pw[0]}/${pw[1]})   P(W|prev L): ${pct(pl[0],pl[1])} (${pl[0]}/${pl[1]})`);
  // specifically: <90s AND prev loss (the live rung-1 hole)
  let h=[0,0]; for(let i=1;i<exec.length;i++){ const gap=exec[i].t-(exec[i-1].t+60);
    if(gap<90 && !exec[i-1].win){ h[1]++; if(exec[i].win)h[0]++; } }
  console.log(`    <90s AND prev LOSS (live rung-1 case): ${pct(h[0],h[1])} ±${ci(h[1])} (${h[0]}/${h[1]})\n`); }
// (2) per-asset follow WR (all signals, not replay-thinned)
{ console.log('(2) per-asset run3-follow WR (all signals):');
  const by={}; for(const s of allSigs){ (by[s.id]=by[s.id]||[0,0])[1]++; if(s.win)by[s.id][0]++; }
  Object.entries(by).map(([id,[w,n]])=>({name:NAMES[id],w,n,p:100*w/n})).sort((a,b)=>b.p-a.p)
    .forEach(x=>console.log(`    ${x.name.padEnd(10)} ${pct(x.w,x.n)} ±${ci(x.n)} (${x.w}/${x.n})`));
  console.log(''); }
// (3) fresh 3-run vs extending (run>=4 at signal time)
{ let f3=[0,0],ext=[0,0];
  for(const s of allSigs){ const t=s.run===3?f3:ext; t[1]++; if(s.win)t[0]++; }
  console.log('(3) fresh 3-run vs extending run (win-press re-fire):');
  console.log(`    fresh (run=3):     ${pct(f3[0],f3[1])} ±${ci(f3[1])} (${f3[0]}/${f3[1]})`);
  console.log(`    extending (run>3): ${pct(ext[0],ext[1])} ±${ci(ext[1])} (${ext[0]}/${ext[1]})\n`); }
