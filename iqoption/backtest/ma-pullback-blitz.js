// MA10x20 Pullback — Blitz anytime-entry (2026-07-05, user). Rule: SMA10 & SMA20 on 1-min closes.
// Uptrend (MA10>MA20): the INSTANT live price pulls back and touches MA10 -> enter HIGHER, 1-min expiry
// from that instant. Re-arm after price climbs back above MA10 (fire once per pullback). Mirror for down.
// Backtested on the 10s cache (only tick-level data supports anytime-entry). MAs use 1-min closes strictly
// BEFORE the forming minute (causal). Entry at the crossing 10s bar's price, settle 60s (6 bars) later.
// BE 53.10% @88.5%. Also tests EMA + a "MA10 rising" filter variant for comparison.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7',1971:'SP500',2300:'USDMXN',2414:'Cocoa',2416:'Cotton',2417:'Sugar',2431:'USDSAR',2432:'USDMYR',2436:'USDPHP',2141:'JUP',2298:'USDBRL'};
const OTC = new Set(Object.keys(NAMES).map(Number));
const BE = 53.10, PAY = 0.885;
const ci = n => n? 196*Math.sqrt(.25/n) : 0;
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+60; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));  // 1-min blitz -> busy 60s
    if(x.win){bal+=PAY*st;streak=0;rung=0;bal0=bal;}else{bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal}; }

// variants: MA type x optional slope filter
const VAR = { 'SMA10x20 (spec)':{ema:false,slope:false}, 'SMA + MA10 rising':{ema:false,slope:true}, 'EMA10x20':{ema:true,slope:false} };
const R = {}; for(const k of Object.keys(VAR)) R[k]=[]; const byAssetMain={};
let days=0,tMin=Infinity,tMax=-Infinity;

for (const idS of Object.keys(bars)) {
  const id=Number(idS); if (!OTC.has(id)) continue;
  const raw = bars[idS]; if(!raw||raw.length<600) continue;
  const b10 = new Map(); for(const b of raw) b10.set(b[0], b);
  const minT0 = Math.floor(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60;
  // 1-min closes (ordered)
  const minClose = new Map(), minList=[];
  for (let t=minT0; t<=minT1; t+=60){ const last=b10.get(t+50); if(last){ minClose.set(t,last[4]); minList.push(t); } }
  days=Math.max(days,(minList[minList.length-1]-minList[0])/86400);
  // SMA/EMA10/20 as of each completed minute
  const smaAt=(mi,p)=>{ if(mi<p-1) return null; let s=0; for(let k=0;k<p;k++){ const c=minClose.get(minList[mi-k]); if(c==null)return null; s+=c; } return s/p; };
  const emaArr=(p)=>{ const k=2/(p+1); const o=new Array(minList.length); let e=null; for(let i=0;i<minList.length;i++){ const c=minClose.get(minList[i]); e = e==null? c : c*k+e*(1-k); o[i]=e; } return o; };
  const e10=emaArr(10), e20=emaArr(20);
  const minIdx=new Map(); minList.forEach((t,i)=>minIdx.set(t,i));
  const settleOf=ts=> b10.get(ts+60)?b10.get(ts+60)[4] : (b10.get(ts+50)&&b10.get(ts+60-10)?b10.get(ts+60-10)[4]:null);

  for(const [name,cfg] of Object.entries(VAR)){
    let armed=null, prevPx=null, busy=0;  // armed: 'up'|'down' = waiting for touch; re-arm after price returns
    for(const b of raw){ const ts=b[0], px=b[4];
      const M = Math.floor(ts/60)*60; const lastMin = M-60; const li=minIdx.get(lastMin);
      if(li==null||li<20){ prevPx=px; continue; }
      const ma10 = cfg.ema? e10[li] : smaAt(li,10);
      const ma20 = cfg.ema? e20[li] : smaAt(li,20);
      if(ma10==null||ma20==null){ prevPx=px; continue; }
      const up = ma10>ma20, dn = ma10<ma20;
      let slopeOk = true;
      if(cfg.slope){ const li3=li-3; const m3 = cfg.ema? e10[li3] : smaAt(li3,10); slopeOk = m3!=null && (up? ma10>m3 : ma10<m3); }
      if(prevPx!=null && ts>=busy){
        // uptrend: price was ABOVE ma10, now touches (<=) ma10 -> enter HIGHER
        if(up && slopeOk && prevPx>ma10 && px<=ma10){
          const st=settleOf(ts); if(st!=null){ const win=st>px?1:0; R[name].push({t:ts,win}); if(name==='SMA10x20 (spec)')(byAssetMain[id]=byAssetMain[id]||[]).push(win); busy=ts+60;
            if(name==='SMA10x20 (spec)'){tMin=Math.min(tMin,ts);tMax=Math.max(tMax,ts);} } }
        // downtrend: price was BELOW ma10, now touches (>=) ma10 -> enter LOWER
        else if(dn && slopeOk && prevPx<ma10 && px>=ma10){
          const st=settleOf(ts); if(st!=null){ const win=st<px?1:0; R[name].push({t:ts,win}); if(name==='SMA10x20 (spec)')(byAssetMain[id]=byAssetMain[id]||[]).push(win); busy=ts+60;
            if(name==='SMA10x20 (spec)'){tMin=Math.min(tMin,ts);tMax=Math.max(tMax,ts);} } }
      }
      prevPx=px;
    }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
console.log(`\n===== MA10x20 PULLBACK · Blitz anytime-entry · OTC-10 · ${days.toFixed(1)}d (10s data) · 1-min expiry · BE ${BE}% =====\n`);
console.log('  variant                 WR ±CI (n)             /day   IS% / OOS%    L7 kills   bal×');
for(const [name,list] of Object.entries(R)){
  if(!list.length){ console.log(`  ${name.padEnd(22)} 0 signals`); continue; }
  const w=list.filter(s=>s.win).length,n=list.length,p=100*w/n;
  const is=list.filter(s=>s.t<SPLIT),oos=list.filter(s=>s.t>=SPLIT);
  const ip=is.length?100*is.filter(s=>s.win).length/is.length:0, op=oos.length?100*oos.filter(s=>s.win).length/oos.length:0;
  const rep=replay(list); const kp=rep.tr?1000*rep.kills/rep.tr:0;
  console.log(`  ${name.padEnd(22)} ${p.toFixed(2)}% ±${ci(n).toFixed(2)} (${String(n).padStart(4)})  ${(n/days).toFixed(0).padStart(4)}  ${ip.toFixed(1)}/${op.toFixed(1)}   ${String(rep.kills).padStart(3)} (${kp.toFixed(1)}/1k)  ${rep.bal.toFixed(2)}  ${p>=BE?'★BE':'FAILS '+(p-BE).toFixed(1)}`);
}
console.log('\n--- SMA10x20 (spec) per-asset (n>=40) ---');
Object.entries(byAssetMain).map(([id,a])=>({name:NAMES[id],w:a.filter(Boolean).length,n:a.length,p:100*a.filter(Boolean).length/a.length}))
  .filter(x=>x.n>=40).sort((a,b)=>b.p-a.p)
  .forEach(x=>console.log(`  ${(x.name||'?').padEnd(12)} ${x.p.toFixed(1)}% ±${ci(x.n).toFixed(1)} (n=${x.n})${x.p>=BE?' ★':''}`));
console.log('');
