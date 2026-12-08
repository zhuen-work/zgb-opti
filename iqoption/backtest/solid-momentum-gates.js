// Momentum / trend-exhaustion gates as ADX COMPLEMENTS (user 2026-07-05 hypothesis: BO+ADX still loses because
// ADX = trend STRENGTH, not whether momentum is still ALIVE vs exhausting). Test filters that detect "momentum
// still pushing" vs "rolling over", on top of BO+ADX. Also directly test the EXHAUSTION subsets (should lose more).
// OTC-20, 15d, IS/OOS 60/40, L7 kill@6. ★ = OOS & IS both >=53.2% at n>=300.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const PAY = 0.885, MAXF = 4;
const wr = a => { const w=a.filter(Boolean).length,n=a.length; return {w,n,pct:n?100*w/n:0,ci:n?196*Math.sqrt(.25/n):0}; };
function emaArr(a,n){const k=2/(n+1);const o=new Array(a.length);let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o[i]=e;}return o;}
function adxArr(H,L,C,P=14){ const n=H.length,adx=new Array(n).fill(null),pdi=new Array(n).fill(null),mdi=new Array(n).fill(null); if(n<2*P+1)return{adx,pdi,mdi};
  let trS=0,pS=0,mS=0; const tr=i=>Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1]));
  const pdm=i=>(H[i]-H[i-1]>L[i-1]-L[i]&&H[i]-H[i-1]>0)?H[i]-H[i-1]:0; const mdm=i=>(L[i-1]-L[i]>H[i]-H[i-1]&&L[i-1]-L[i]>0)?L[i-1]-L[i]:0;
  for(let i=1;i<=P;i++){trS+=tr(i);pS+=pdm(i);mS+=mdm(i);}
  let dxSum=0,dxN=0,av=null;
  for(let i=P+1;i<n;i++){trS=trS-trS/P+tr(i);pS=pS-pS/P+pdm(i);mS=mS-mS/P+mdm(i);const pd=trS?100*pS/trS:0,md=trS?100*mS/trS:0;const dx=(pd+md)?100*Math.abs(pd-md)/(pd+md):0;if(av==null){dxSum+=dx;dxN++;if(dxN===P)av=dxSum/P;}else av=(av*(P-1)+dx)/P;pdi[i]=pd;mdi[i]=md;adx[i]=av;}
  return {adx,pdi,mdi};
}
function aroonAt(H,L,i,P=14){ if(i<P)return null; let hi=-Infinity,lo=Infinity,hIdx=i,lIdx=i; for(let k=0;k<=P;k++){const j=i-k; if(H[j]>hi){hi=H[j];hIdx=j;} if(L[j]<lo){lo=L[j];lIdx=j;}} return {up:100*(P-(i-hIdx))/P, down:100*(P-(i-lIdx))/P}; }
const sigs=[]; let days=0,tMin=Infinity,tMax=-Infinity;
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw=D.bars[idS]; if(!raw||raw.length<300) continue;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  const {adx,pdi,mdi}=adxArr(H,L,C);
  const e12=emaArr(C,12),e26=emaArr(C,26),macd=C.map((_,i)=>e12[i]-e26[i]),sig=emaArr(macd,9),hist=macd.map((m,i)=>m-sig[i]);
  const bandsAt=t=>{ let up=null,lo=null; for(let k=2;k<=120&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  for (let i=125;i<raw.length-1;i++){
    if (F[i+1]!==F[i]+60||F[i]!==F[i-1]+60) continue;
    const oB=O[i],cB=C[i],nxt=C[i+1]; if(nxt===cB||adx[i]==null||adx[i-3]==null) continue;
    const {up,lo}=bandsAt(F[i]);
    for(let nf=1;nf<=MAXF;nf++){ const oA=O[i-(nf+1)],cA=C[i-(nf+1)]; if(oA==null) break;
      let dir=null;
      if(lo!=null&&cA<lo&&cA<oA&&cB<oB&&mdi[i]>adx[i]){ let ok=true,lw=Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k],fl=L[i-k]; if(fc<fo){ok=false;break;} if(fl<lw)lw=fl;} if(ok&&cB<lw)dir='LOWER'; }
      if(!dir&&up!=null&&cA>up&&cA>oA&&cB>oB&&pdi[i]>adx[i]){ let ok=true,hw=-Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k],fh=H[i-k]; if(fc>fo){ok=false;break;} if(fh>hw)hw=fh;} if(ok&&cB>hw)dir='HIGHER'; }
      if(!dir) continue;
      const win = dir==='HIGHER'? nxt>cB : nxt<cB;
      const H1=dir==='HIGHER';
      const ar=aroonAt(H,L,i);
      sigs.push({ t:F[i], win,
        adxRising: adx[i] >= adx[i-3],
        diSpreadNow: H1? pdi[i]-mdi[i] : mdi[i]-pdi[i],
        diSpreadWiden: (H1? pdi[i]-mdi[i] : mdi[i]-pdi[i]) >= (H1? pdi[i-3]-mdi[i-3] : mdi[i-3]-pdi[i-3]),
        histAlign: H1? hist[i]>0 : hist[i]<0,
        histExpand: (H1? hist[i]>0 : hist[i]<0) && Math.abs(hist[i])>=Math.abs(hist[i-1]),
        histShrink: (H1? hist[i]>0 : hist[i]<0) && Math.abs(hist[i])<Math.abs(hist[i-1]),
        roc3align: H1? (C[i]-C[i-3])>0 : (C[i]-C[i-3])<0,
        roc5align: H1? (C[i]-C[i-5])>0 : (C[i]-C[i-5])<0,
        aroonAlign: ar? (H1? ar.up>ar.down : ar.down>ar.up) : false,
        aroonStrong: ar? (H1? ar.up>=70&&ar.up>ar.down : ar.down>=70&&ar.down>ar.up) : false,
      });
      tMin=Math.min(tMin,F[i]); tMax=Math.max(tMax,F[i]); break;
    }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0,W=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+120; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(x.win){W++;bal+=PAY*st;streak=0;rung=0;bal0=bal;} else {bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills}; }
function ev(name,pred){ const sel=sigs.filter(pred); const is=sel.filter(s=>s.t<SPLIT),oos=sel.filter(s=>s.t>=SPLIT);
  const ri=wr(is.map(s=>s.win)),ro=wr(oos.map(s=>s.win)),ra=wr(sel.map(s=>s.win)); const rep=replay(sel);
  const flag=(ro.n>=300&&ro.pct>=53.2&&ri.pct>=53.2)?' ★CLEARS BE':'';
  console.log(`  ${name.padEnd(30)} ${String(ra.n).padStart(5)} (${(ra.n/days).toFixed(0).padStart(3)}/d) · all ${ra.pct.toFixed(1)}% · IS ${ri.pct.toFixed(1)}% (${ri.n}) · OOS ${ro.pct.toFixed(1)}% (${ro.n}) · kills ${rep.kills}${flag}`); }
console.log(`\n===== MOMENTUM/EXHAUSTION gates on BO+ADX · OTC-20 · ${days.toFixed(1)}d · ${sigs.length} sigs · BE 53.2% =====`);
console.log('--- baseline ---');
ev('BO+ADX', ()=>true);
console.log('--- "momentum ALIVE" gates (should HELP) ---');
ev('+ ADX rising', s=>s.adxRising);
ev('+ DI-spread widening', s=>s.diSpreadWiden);
ev('+ MACD hist aligned', s=>s.histAlign);
ev('+ MACD hist expanding', s=>s.histExpand);
ev('+ ROC(3) aligned', s=>s.roc3align);
ev('+ ROC(5) aligned', s=>s.roc5align);
ev('+ Aroon aligned', s=>s.aroonAlign);
ev('+ Aroon strong(>=70)', s=>s.aroonStrong);
ev('+ ADXrise + histExpand', s=>s.adxRising&&s.histExpand);
ev('+ ADXrise + ROC3', s=>s.adxRising&&s.roc3align);
ev('+ histExpand + ROC3', s=>s.histExpand&&s.roc3align);
console.log('--- EXHAUSTION subsets (test the hypothesis: these should LOSE more) ---');
ev('[exh] ADX falling', s=>!s.adxRising);
ev('[exh] MACD hist shrinking', s=>s.histShrink);
ev('[exh] DI-spread narrowing', s=>!s.diSpreadWiden);
ev('[exh] ROC(3) against', s=>!s.roc3align);
console.log('\n(★ = OOS & IS both >=53.2% at n>=300)\n');
