// FCB "fade-then-enter" vs "wick-break-then-enter" (2026-07-05, user ask). Same OTC-20 1-min cache,
// same 2-2 fractal bands, same L7 kill@6 replay, same IS/OOS 60/40 split. BE 53.10% @88.5%.
//
// Shared setup: breakout candle beyond band, then nf fade candles (same colour, pulling back toward band).
//   Let j = index of the LAST fade candle.
// FADE-entry   : enter the candle right after the fades (j+1), in the BREAKOUT-continuation direction.
//                win = C[j+1] vs C[j].   (no confirmation — earliest possible entry)
// WICK-break   : the candle after the fades (j+1 = "signal B") must CLOSE past the fade-cluster extreme
//                wick; then enter j+2. win = C[j+2] vs C[j+1].   (= the LIVE rule, one candle later)
// Also: FADE-rev (enter j+1 AGAINST the breakout = the pullback continues) as a sanity/mirror.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const PAY = 0.885, MAXF = 4, LOOK = 120;
const wr = a => { const w=a.filter(Boolean).length,n=a.length; return {w,n,pct:n?100*w/n:0}; };
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+120; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(x.win){bal+=PAY*st;streak=0;rung=0;bal0=bal;}else{bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal}; }

const S = { 'FADE-entry (cont)': [], 'FADE-F1 only': [], 'FADE-rev (against)': [], 'WICK-break (LIVE)': [] };
let days=0,tMin=Infinity,tMax=-Infinity;
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw=D.bars[idS]; if(!raw||raw.length<300) continue;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  const fcbAt=t=>{ let up=null,lo=null; for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  // iterate j = last fade candle. Need j+2 to exist (for wick-break settlement).
  for (let j=126;j<raw.length-2;j++){
    // require contiguous 1-min bars around the window we touch
    if (F[j+1]!==F[j]+60 || F[j+2]!==F[j+1]+60 || F[j]!==F[j-1]+60) continue;
    const {up,lo}=fcbAt(F[j]);   // bands as of the last fade candle
    if(up==null&&lo==null) continue;
    for(let nf=1;nf<=MAXF;nf++){ const bi=j-nf;   // breakout candle index
      const oBk=O[bi],cBk=C[bi]; if(oBk==null) break;
      // LOWER breakout: breakout red below lower band, nf GREEN fades (c>=o) at bi+1..j
      let dir=null, band=null;
      if(lo!=null&&cBk<lo&&cBk<oBk){ let ok=true,wick=Infinity; for(let k=1;k<=nf;k++){const fo=O[bi+k],fc=C[bi+k]; if(fo==null||fc==null||fc<fo){ok=false;break;} if(L[bi+k]<wick)wick=L[bi+k];} if(ok){dir='LOWER';band=lo;var W=wick;} }
      if(!dir&&up!=null&&cBk>up&&cBk>oBk){ let ok=true,wick=-Infinity; for(let k=1;k<=nf;k++){const fo=O[bi+k],fc=C[bi+k]; if(fo==null||fc==null||fc>fo){ok=false;break;} if(H[bi+k]>wick)wick=H[bi+k];} if(ok){dir='HIGHER';band=up;W=wick;} }
      if(!dir) continue;
      const H1 = dir==='HIGHER';
      // FADE-entry: enter j+1, continuation dir. ref = C[j], settle C[j+1].
      const cJ=C[j], cJ1=C[j+1]; if(cJ1===cJ){} else {
        const winCont = H1 ? (cJ1>cJ?1:0) : (cJ1<cJ?1:0);
        S['FADE-entry (cont)'].push({t:F[j],win:winCont});
        S['FADE-rev (against)'].push({t:F[j],win:1-winCont});
        if(nf===1) S['FADE-F1 only'].push({t:F[j],win:winCont});
      }
      // WICK-break: candle j+1 (=B) must close past the fade wick in continuation dir; enter j+2.
      const cB=C[j+1], oB=O[j+1];
      const bColOk = H1 ? cB>oB : cB<oB;
      const wickBroke = H1 ? cB>W : cB<W;
      if(bColOk && wickBroke){ const cJ2=C[j+2]; if(cJ2!==cB){ const winW = H1 ? (cJ2>cB?1:0) : (cJ2<cB?1:0); S['WICK-break (LIVE)'].push({t:F[j+1],win:winW}); } }
      tMin=Math.min(tMin,F[j]); tMax=Math.max(tMax,F[j]);
      break; // first matching nf only (matches live)
    }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
console.log(`\n===== FCB fade-entry vs wick-break · OTC-20 · ${days.toFixed(1)}d · BE 53.10% =====\n`);
console.log('  variant               all%    OOS%      replay-trades  kills   kills/1000tr');
for (const [name,list] of Object.entries(S)) {
  if(!list.length){ console.log(`  ${name.padEnd(20)} 0`); continue; }
  const oos=list.filter(s=>s.t>=SPLIT);
  const ra=wr(list.map(s=>s.win)),ro=wr(oos.map(s=>s.win)); const rep=replay(list);
  const kp=rep.tr?1000*rep.kills/rep.tr:0;
  console.log(`  ${name.padEnd(20)} ${ra.pct.toFixed(2)}  ${ro.pct.toFixed(2)}(${String(ro.n).padStart(4)})   ${String(rep.tr).padStart(6)}       ${String(rep.kills).padStart(4)}    ${kp.toFixed(1)}`);
}
console.log('\n(kills/1000tr = kills per 1000 ACTUAL placed trades — normalises for volume. 1-pos busy-window, kill@6)\n');
