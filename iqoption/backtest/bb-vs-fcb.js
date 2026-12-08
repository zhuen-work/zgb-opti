// Bollinger Bands breakout vs Fractal Chaos Bands wick-break — like-for-like (2026-07-05, user ask).
// Same OTC-20 1-min cache, same live-exact windowed wilderADX gate available, same L7 kill@6 replay,
// same IS/OOS 60/40 time-split, same 2-min (next-candle) settlement. BE 53.10% @88.5% payout.
// BB variants tested:
//   BB-cont   : close breaks OUTSIDE band(20,k) → enter SAME dir next candle (classic momentum breakout)
//   BB-fade   : close breaks OUTSIDE band → enter OPPOSITE next candle (mean-reversion)
//   BB-wick   : FCB-wick STRUCTURE but band = BB instead of fractal: breakout candle closes beyond band →
//               1-4 fades (same colour toward band) → signal closes past fade-cluster wick → enter (reversion)
// FCB-wick baseline = the LIVE rule (2-2 fractal bands, same wick structure).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const PAY = 0.885, MAXF = 4, BBP = 20, BBK = 2.0;
const wr = a => { const w=a.filter(Boolean).length,n=a.length; return {w,n,pct:n?100*w/n:0}; };
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+120; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(x.win){bal+=PAY*st;streak=0;rung=0;bal0=bal;}else{bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal}; }

const S = { 'FCB-wick': [], 'BB-cont': [], 'BB-fade': [], 'BB-wick': [] };
let days=0,tMin=Infinity,tMax=-Infinity;
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw=D.bars[idS]; if(!raw||raw.length<300) continue;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  // rolling BB(20,2) at close i
  const bb=i=>{ if(i<BBP-1) return null; let s=0; for(let k=0;k<BBP;k++)s+=C[i-k]; const mean=s/BBP;
    let v=0; for(let k=0;k<BBP;k++){const d=C[i-k]-mean;v+=d*d;} const sd=Math.sqrt(v/BBP); return {mean,up:mean+BBK*sd,lo:mean-BBK*sd}; };
  // fractal 2-2 bands as of t (live FCB scan)
  const fcbAt=t=>{ let up=null,lo=null; for(let k=2;k<=120&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  for (let i=125;i<raw.length-1;i++){
    if (F[i+1]!==F[i]+60||F[i]!==F[i-1]+60) continue;
    const oB=O[i],cB=C[i],nxt=C[i+1]; if(nxt===cB) continue;
    const t=F[i], winH = nxt>cB?1:0, winL = nxt<cB?1:0;
    const b=bb(i);
    // BB-cont / BB-fade: signal candle B closes beyond BB band
    if(b){
      if(cB>b.up){ S['BB-cont'].push({t,win:winH}); S['BB-fade'].push({t,win:winL}); }
      else if(cB<b.lo){ S['BB-cont'].push({t,win:winL}); S['BB-fade'].push({t,win:winH}); }
    }
    // wick-break structure (shared): breakout candle A beyond band, nf fades toward band, B closes past fade wick
    const wickScan=(band_lo,band_up,tag)=>{
      for(let nf=1;nf<=MAXF;nf++){ const oA=O[i-(nf+1)],cA=C[i-(nf+1)]; if(oA==null) break;
        // LOWER
        if(band_lo!=null&&cA<band_lo&&cA<oA&&cB<oB){ let ok=true,w=Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k]; if(fc<fo){ok=false;break;} if(L[i-k]<w)w=L[i-k];} if(ok&&cB<w){S[tag].push({t,win:winL});return;} }
        // HIGHER
        if(band_up!=null&&cA>band_up&&cA>oA&&cB>oB){ let ok=true,w=-Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k]; if(fc>fo){ok=false;break;} if(H[i-k]>w)w=H[i-k];} if(ok&&cB>w){S[tag].push({t,win:winH});return;} }
      }
    };
    const fb=fcbAt(t); wickScan(fb.lo,fb.up,'FCB-wick');
    if(b) wickScan(b.lo,b.up,'BB-wick');
    tMin=Math.min(tMin,t); tMax=Math.max(tMax,t);
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
console.log(`\n===== BB breakout variants vs FCB wick-break · OTC-20 · ${days.toFixed(1)}d · BB(${BBP},${BBK}) · BE 53.10% =====\n`);
console.log('  variant        n      /day   all%    IS%     OOS%    L7 kills   bal×');
for (const [name,list] of Object.entries(S)) {
  if(!list.length){ console.log(`  ${name.padEnd(12)} 0`); continue; }
  const is=list.filter(s=>s.t<SPLIT),oos=list.filter(s=>s.t>=SPLIT);
  const ra=wr(list.map(s=>s.win)),ri=wr(is.map(s=>s.win)),ro=wr(oos.map(s=>s.win)); const rep=replay(list);
  const flag=(ro.n>=300&&ro.pct>=53.1&&ri.pct>=53.1)?'  ★CLEARS BE':'';
  console.log(`  ${name.padEnd(12)} ${String(ra.n).padStart(5)}  ${(ra.n/days).toFixed(0).padStart(4)}  ${ra.pct.toFixed(2)}  ${ri.pct.toFixed(2)}(${ri.n})  ${ro.pct.toFixed(2)}(${ro.n})  ${String(rep.kills).padStart(4)}      ${rep.bal.toFixed(2)}${flag}`);
}
console.log('\n(same 2-min settlement, 1-position busy-window replay, base 0.5476%/bal, kill@6)\n');
