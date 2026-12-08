// FCB fade-entry vs wick-break — WITH the live ADX DI gate + DI-spread-widening gate (2026-07-05, user ask).
// Same geometry as fade-vs-wick.js but both variants now pass the SAME hand gates the live bot applies
// (live-exact windowed wilderADX(100) at the decision candle; DI-widen vs 3 bars prior). This makes the
// wick row directly comparable to the deployed config (ML meta-gate is a further online layer on top —
// noted separately; it reduces frequency but not the relative ranking). OTC-20 15d, L7 kill@6, 60/40 split.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const PAY = 0.885, MAXF = 4, LOOK = 120, WARM = 100, LB = 3;
const wr = a => { const w=a.filter(Boolean).length,n=a.length; return {w,n,pct:n?100*w/n:0}; };
function wilderADX(H,L,C,P=14){ const n=H.length; if(n<2*P+1) return null; let trS=0,pS=0,mS=0;
  const tr=i=>Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1]));
  const pdm=i=>(H[i]-H[i-1]>L[i-1]-L[i]&&H[i]-H[i-1]>0)?H[i]-H[i-1]:0;
  const mdm=i=>(L[i-1]-L[i]>H[i]-H[i-1]&&L[i-1]-L[i]>0)?L[i-1]-L[i]:0;
  for(let i=1;i<=P;i++){trS+=tr(i);pS+=pdm(i);mS+=mdm(i);}
  let adx=null,dxSum=0,dxN=0,pdi=0,mdi=0;
  for(let i=P+1;i<n;i++){trS=trS-trS/P+tr(i);pS=pS-pS/P+pdm(i);mS=mS-mS/P+mdm(i);pdi=trS?100*pS/trS:0;mdi=trS?100*mS/trS:0;const dx=(pdi+mdi)?100*Math.abs(pdi-mdi)/(pdi+mdi):0;if(adx==null){dxSum+=dx;dxN++;if(dxN===P)adx=dxSum/P;}else adx=(adx*(P-1)+dx)/P;}
  return adx==null?null:{adx,plusDI:pdi,minusDI:mdi};
}
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+120; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(x.win){bal+=PAY*st;streak=0;rung=0;bal0=bal;}else{bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal}; }

const S = { 'FADE-entry +ADX+DIw': [], 'FADE-entry +ADX only': [], 'WICK-break +ADX+DIw (LIVE)': [], 'WICK-break +ADX only': [] };
let days=0,tMin=Infinity,tMax=-Infinity;
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw=D.bars[idS]; if(!raw||raw.length<400) continue;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  const idx=new Map(); F.forEach((f,i)=>idx.set(f,i));
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  const adxAtFrame=endF=>{ const ei=idx.get(endF); if(ei==null||ei<WARM-1) return null; const hi=[],lo=[],cl=[]; for(let k=WARM-1;k>=0;k--){const j=ei-k; hi.push(H[j]);lo.push(L[j]);cl.push(C[j]);} return wilderADX(hi,lo,cl,14); };
  const fcbAt=t=>{ let up=null,lo=null; for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  const gate=(endF,H1)=>{ const a=adxAtFrame(endF); if(!a) return null; const ap=adxAtFrame(endF-LB*60);
    const dirDI=H1?a.plusDI:a.minusDI, oppDI=H1?a.minusDI:a.plusDI;
    const adxOk = dirDI>a.adx;
    let diwOk=false; if(ap){ const sp=dirDI-oppDI, spP=H1?ap.plusDI-ap.minusDI:ap.minusDI-ap.plusDI; diwOk = sp>=spP; }
    return {adxOk, diwOk}; };
  for (let j=126;j<raw.length-2;j++){
    if (F[j+1]!==F[j]+60 || F[j+2]!==F[j+1]+60 || F[j]!==F[j-1]+60) continue;
    const {up,lo}=fcbAt(F[j]);
    if(up==null&&lo==null) continue;
    for(let nf=1;nf<=MAXF;nf++){ const bi=j-nf; const oBk=O[bi],cBk=C[bi]; if(oBk==null) break;
      let dir=null, band=null, W=null;
      if(lo!=null&&cBk<lo&&cBk<oBk){ let ok=true,wick=Infinity; for(let k=1;k<=nf;k++){const fo=O[bi+k],fc=C[bi+k]; if(fo==null||fc==null||fc<fo){ok=false;break;} if(L[bi+k]<wick)wick=L[bi+k];} if(ok){dir='LOWER';band=lo;W=wick;} }
      if(!dir&&up!=null&&cBk>up&&cBk>oBk){ let ok=true,wick=-Infinity; for(let k=1;k<=nf;k++){const fo=O[bi+k],fc=C[bi+k]; if(fo==null||fc==null||fc>fo){ok=false;break;} if(H[bi+k]>wick)wick=H[bi+k];} if(ok){dir='HIGHER';band=up;W=wick;} }
      if(!dir) continue;
      const H1 = dir==='HIGHER';
      // FADE-entry: decision at close of j, ADX gate at F[j]; enter j+1.
      const gF = gate(F[j], H1);
      if(gF){ const cJ=C[j], cJ1=C[j+1]; if(cJ1!==cJ){ const win=H1?(cJ1>cJ?1:0):(cJ1<cJ?1:0);
        if(gF.adxOk){ S['FADE-entry +ADX only'].push({t:F[j],win}); if(gF.diwOk) S['FADE-entry +ADX+DIw'].push({t:F[j],win}); } } }
      // WICK-break: signal candle B=j+1 must close past wick; ADX gate at F[j+1]; enter j+2.
      const cB=C[j+1], oB=O[j+1];
      const bColOk = H1 ? cB>oB : cB<oB, wickBroke = H1 ? cB>W : cB<W;
      if(bColOk && wickBroke){ const gW = gate(F[j+1], H1);
        if(gW){ const cJ2=C[j+2]; if(cJ2!==cB){ const win=H1?(cJ2>cB?1:0):(cJ2<cB?1:0);
          if(gW.adxOk){ S['WICK-break +ADX only'].push({t:F[j+1],win}); if(gW.diwOk) S['WICK-break +ADX+DIw (LIVE)'].push({t:F[j+1],win}); } } } }
      tMin=Math.min(tMin,F[j]); tMax=Math.max(tMax,F[j]);
      break;
    }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
console.log(`\n===== FCB fade vs wick — GATED (live ADX + DI-widen) · OTC-20 · ${days.toFixed(1)}d · BE 53.10% =====\n`);
console.log('  variant                       /day   all%    OOS%       replay-tr  kills  kills/1000tr');
for (const [name,list] of Object.entries(S)) {
  if(!list.length){ console.log(`  ${name.padEnd(28)} 0`); continue; }
  const oos=list.filter(s=>s.t>=SPLIT);
  const ra=wr(list.map(s=>s.win)),ro=wr(oos.map(s=>s.win)); const rep=replay(list);
  const kp=rep.tr?1000*rep.kills/rep.tr:0;
  console.log(`  ${name.padEnd(28)} ${(ra.n/days).toFixed(0).padStart(4)}  ${ra.pct.toFixed(2)}  ${ro.pct.toFixed(2)}(${String(ro.n).padStart(4)})  ${String(rep.tr).padStart(6)}    ${String(rep.kills).padStart(4)}   ${kp.toFixed(1)}`);
}
console.log('\n(kills/1000tr normalises for volume. ML meta-gate = further online layer on top; cuts frequency ~50%, not the ranking)\n');
