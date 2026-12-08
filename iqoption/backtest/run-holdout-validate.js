// HOLDOUT VALIDATION — 2026-07-08
// Candidates found on the 10s cache (10 assets, Jun27-Jul4):
//   run3-follow (base)        51.09% ±0.62
//   Q-follow N3 cap0.75       52.69% ±2.07  (quiet runs -> momentum)
//   L-fade  N3 floor1.0       51.99% ±2.37  (loud runs  -> exhaustion)
// Validate on solid-candles.json: 46 assets x 1-min x 15d (Jun19-Jul4).
// Holdout slices: (A) 36 UNSEEN assets, full window. (B) seen 10 assets, UNSEEN Jun19-27 window. (C) everything.
// 1-min mechanics: signal on candles i-N+1..i -> enter at open of candle i+1, settle at close of candle i+1 (60s).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const bars = D.bars;
const SEEN = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319]);
const T_SEEN_START = Date.parse('2026-06-27T11:33:00Z')/1000; // start of the 10s cache window
const BE = 53.5;
const ci = n => n ? 196*Math.sqrt(0.25/n) : 0;

const CFGS = {
  'run3-follow (base)':   {N:3},
  'Q-follow N3 cap0.75':  {N:3, cap:0.75},
  'Q-follow N3 cap1.0':   {N:3, cap:1.0},
  'L-fade N3 floor1.0':   {N:3, floor:1.0, fade:true},
};

// per-asset signal collection
const SIG = {}; for (const k of Object.keys(CFGS)) SIG[k] = [];
for (const idS of Object.keys(bars)) {
  const id = Number(idS);
  const M = (bars[idS]||[]).map(b=>({t:b[0],o:b[1],h:b[2],l:b[3],c:b[4]}));
  if (M.length < 100) continue;
  const body30 = new Array(M.length).fill(null);
  { let q=[],s=0; for(let i=0;i<M.length;i++){ const b=Math.abs(M[i].c-M[i].o); q.push(b); s+=b; if(q.length>30)s-=q.shift(); if(q.length===30)body30[i]=s/30; } }
  for (const [name,o] of Object.entries(CFGS)) {
    let busy = 0;
    for (let i = o.N; i < M.length-1; i++) {
      if (M[i+1].t !== M[i].t + 60) continue;       // need contiguous next candle
      if (M[i].t + 60 < busy) continue;
      if (body30[i] == null) continue;
      let up=0,dn=0,ok=true;
      for (let k=i-o.N+1;k<=i;k++){ const m=M[k]; if(m.c>m.o)up++; else if(m.c<m.o)dn++;
        const bd=Math.abs(m.c-m.o)/body30[i];
        if (o.cap!=null && bd>o.cap) ok=false;
        if (o.floor!=null && bd<o.floor) ok=false; }
      if (!ok) continue;
      let runDir=null; if(up===o.N)runDir='H'; else if(dn===o.N)runDir='L';
      if (!runDir) continue;
      const dir = o.fade ? (runDir==='H'?'L':'H') : runDir;
      const e = M[i+1];
      if (e.c === e.o) continue; // equal -> refund, excluded
      const win = dir==='H' ? e.c>e.o : e.c<e.o;
      SIG[name].push({ id, t: e.t, win });
      busy = e.t + 60;
    }
  }
}

const slices = {
  'A: 36 unseen assets (15d)':   s => !SEEN.has(s.id),
  'B: 10 seen assets, unseen Jun19-27': s => SEEN.has(s.id) && s.t < T_SEEN_START,
  'C: seen assets, seen window (sanity)': s => SEEN.has(s.id) && s.t >= T_SEEN_START,
  'ALL':                          () => true,
};

console.log(`\n===== HOLDOUT VALIDATION · 46 assets x 1-min x 15d · BE ${BE}% =====\n`);
for (const [name] of Object.entries(CFGS)) {
  console.log(`--- ${name} ---`);
  for (const [sl, f] of Object.entries(slices)) {
    const a = SIG[name].filter(f);
    if (!a.length) { console.log(`  ${sl.padEnd(38)} 0 signals`); continue; }
    const n=a.length,w=a.filter(x=>x.win).length,p=100*w/n;
    console.log(`  ${sl.padEnd(38)} ${p.toFixed(2)}% ±${ci(n).toFixed(2)} (n=${String(n).padStart(6)})${p>=BE?' ★BE':p>=52?' ◆':''}`);
  }
  console.log('');
}

// per-asset table for the two gated candidates on slice A (unseen assets) — is the effect broad or concentrated?
const NAMES2 = {76:'EURUSD',78:'GBPUSD',84:'USDJPY',1382:'AUDUSD?',1383:'USDCAD?',1857:'?1857',1941:'?1941',1971:'SP500',1973:'?1973',2045:'FR40',2048:'?2048',2050:'?2050',2113:'AUDJPY',2119:'?2119',2123:'USDSEK',2127:'?2127',2130:'?2130',2141:'JUP',2155:'?2155',2168:'?2168',2181:'?2181',2201:'?2201',2270:'?2270',2298:'USDBRL',2300:'USDMXN',2304:'?2304',2323:'?2323',2402:'?2402',2404:'?2404',2414:'Cocoa',2416:'Cotton',2417:'Sugar',2431:'USDSAR',2432:'USDMYR',2436:'USDPHP',2438:'?2438'};
for (const nm of ['Q-follow N3 cap0.75','L-fade N3 floor1.0']) {
  console.log(`--- per-asset (unseen only): ${nm} ---`);
  const by = {};
  for (const s of SIG[nm]) { if (SEEN.has(s.id)) continue; (by[s.id]=by[s.id]||[]).push(s.win); }
  Object.entries(by).map(([id,a])=>({id,name:NAMES2[id]||('#'+id),w:a.filter(Boolean).length,n:a.length}))
    .map(x=>({...x,p:100*x.w/x.n})).filter(x=>x.n>=100).sort((a,b)=>b.p-a.p)
    .forEach(x=>console.log(`  ${x.name.padEnd(10)} ${x.p.toFixed(1)}% ±${ci(x.n).toFixed(1)} (n=${x.n})${x.p>=BE?' ★':x.p>=52?' ◆':''}`));
  console.log('');
}
