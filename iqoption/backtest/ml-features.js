// ML meta-labeler STEP 1 — feature extraction (2026-07-05)
// Replays the UNGATED FCB wick-break rule (live evalAssetFCBWick geometry, live-exact windowed
// wilderADX) over the full 46-asset 1-min cache and emits every signal with ~25 causal
// market-condition features + win label. ADX/DI-widen hand-gates are recorded as FEATURES/flags,
// not filters — the ML learns which conditions to take.
// Output: logs/ml-signals.json  { meta, sigs: [...] }
const fs = require('fs'), path = require('path');
const LOGS = path.join(__dirname, '..', 'logs');
const D = JSON.parse(fs.readFileSync(path.join(LOGS, 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const MAXF = 4, WARM = 100, LB = 3;

function wilderADX(H,L,C,P=14){ const n=H.length; if(n<2*P+1) return null; let trS=0,pS=0,mS=0;
  const tr=i=>Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1]));
  const pdm=i=>(H[i]-H[i-1]>L[i-1]-L[i]&&H[i]-H[i-1]>0)?H[i]-H[i-1]:0;
  const mdm=i=>(L[i-1]-L[i]>H[i]-H[i-1]&&L[i-1]-L[i]>0)?L[i-1]-L[i]:0;
  for(let i=1;i<=P;i++){trS+=tr(i);pS+=pdm(i);mS+=mdm(i);}
  let adx=null,dxSum=0,dxN=0,pdi=0,mdi=0;
  for(let i=P+1;i<n;i++){trS=trS-trS/P+tr(i);pS=pS-pS/P+pdm(i);mS=mS-mS/P+mdm(i);pdi=trS?100*pS/trS:0;mdi=trS?100*mS/trS:0;const dx=(pdi+mdi)?100*Math.abs(pdi-mdi)/(pdi+mdi):0;if(adx==null){dxSum+=dx;dxN++;if(dxN===P)adx=dxSum/P;}else adx=(adx*(P-1)+dx)/P;}
  return adx==null?null:{adx,plusDI:pdi,minusDI:mdi};
}
function emaArr(a,n){const k=2/(n+1);const o=new Array(a.length);let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o[i]=e;}return o;}
function cmoAt(C,i,P=14){ if(i<P)return 0; let up=0,dn=0; for(let k=0;k<P;k++){const d=C[i-k]-C[i-k-1]; if(d>0)up+=d; else dn-=d;} return (up+dn)?100*(up-dn)/(up+dn):0; }

const sigs=[]; let assetsUsed=0;
const rollWR = new Map();   // assetId -> array of last outcomes (causal, per-asset)
const globalOut = [];       // global rolling outcomes (causal)

// deterministic asset order for reproducibility
const ids = Object.keys(D.bars).map(Number).sort((a,b)=>a-b);
// First pass builds per-asset signal lists; rolling WRs need TIME order across assets,
// so collect raw signals first, then sort by t and fill rolling features prequentially.
const rawSigs=[];
for (const id of ids) {
  const raw=D.bars[id]; if(!raw||raw.length<400) continue; assetsUsed++;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  const idx=new Map(); F.forEach((f,i)=>idx.set(f,i));
  const e12=emaArr(C,12),e26=emaArr(C,26),macd=C.map((_,i)=>e12[i]-e26[i]),sg=emaArr(macd,9),hist=macd.map((m,i)=>m-sg[i]);
  // rolling ATRs
  const trArr=C.map((_,i)=>i?Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1])):H[0]-L[0]);
  const atrN=(i,P)=>{ if(i<P)return null; let s=0; for(let k=0;k<P;k++)s+=trArr[i-k]; return s/P; };
  const adxAtFrame=endF=>{ const ei=idx.get(endF); if(ei==null||ei<WARM-1) return null; const hi=[],lo=[],cl=[]; for(let k=WARM-1;k>=0;k--){const j=ei-k; hi.push(H[j]);lo.push(L[j]);cl.push(C[j]);} return wilderADX(hi,lo,cl,14); };
  const bandsAt=t=>{ let up=null,lo=null; for(let k=2;k<=120&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  for (let i=130;i<raw.length-1;i++){
    if (F[i+1]!==F[i]+60||F[i]!==F[i-1]+60) continue;
    const oB=O[i],cB=C[i],nxt=C[i+1]; if(nxt===cB) continue;
    const atr=atrN(i,14); if(!atr) continue;
    const atr100=atrN(i,100)||atr;
    const {up,lo}=bandsAt(F[i]);
    if(up==null&&lo==null) continue;
    let a=null, ap=null; // lazily computed (expensive)
    for(let nf=1;nf<=MAXF;nf++){ const bi=i-(nf+1); if(bi<1) break; const oA=O[bi],cA=C[bi]; if(oA==null) break;
      let dir=null, band=null;
      if(lo!=null&&cA<lo&&cA<oA&&cB<oB){ let ok=true,w=Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k]; if(fc<fo){ok=false;break;} if(L[i-k]<w)w=L[i-k];} if(ok&&cB<w){dir='LOWER';band=lo; var wick=w;} }
      if(!dir&&up!=null&&cA>up&&cA>oA&&cB>oB){ let ok=true,w=-Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k]; if(fc>fo){ok=false;break;} if(H[i-k]>w)w=H[i-k];} if(ok&&cB>w){dir='HIGHER';band=up; wick=w; } }
      if(!dir) continue;
      if(a===null){ a=adxAtFrame(F[i])||false; ap=adxAtFrame(F[i]-LB*60)||false; }
      if(!a) break;
      const H1=dir==='HIGHER';
      const dirDI=H1?a.plusDI:a.minusDI, oppDI=H1?a.minusDI:a.plusDI;
      const spread=dirDI-oppDI;
      const spreadPrev=ap?(H1?ap.plusDI-ap.minusDI:ap.minusDI-ap.plusDI):spread;
      // fade cluster stats
      let fHi=-Infinity,fLo=Infinity,fBody=0;
      for(let k=nf;k>=1;k--){ if(H[i-k]>fHi)fHi=H[i-k]; if(L[i-k]<fLo)fLo=L[i-k]; fBody+=Math.abs(C[i-k]-O[i-k]); }
      // same-colour run ending at B
      let run=1; for(let k=1;k<=6;k++){ const s1=Math.sign(C[i-k]-O[i-k]),s0=Math.sign(cB-oB); if(s1===s0&&s1!==0)run++; else break; }
      const hr=Math.floor((F[i]%86400)/3600);
      rawSigs.push({ t:F[i], asset:id, otc:OTC.has(id)?1:0, dir:H1?1:0, nf,
        win:(H1?nxt>cB:nxt<cB)?1:0,
        adx:a.adx, dirDI, oppDI, spread, spreadChg:spread-spreadPrev,
        adxChg: ap? a.adx-ap.adx : 0,
        atrReg: atr/atr100,
        bodyA: Math.abs(cA-O[i-(nf+1)])/atr,
        breakMag: (H1? cA-band : band-cA)/atr,
        sigBody: Math.abs(cB-oB)/atr,
        wickMargin: (H1? cB-wick : wick-cB)/atr,
        bandDist: Math.abs(cB-band)/atr,
        fadeSpan: (fHi-fLo)/atr,
        fadeBodyAvg: fBody/nf/atr,
        run,
        cmo: cmoAt(C,i),
        macdH: hist[i]/atr,
        macdShrink: Math.abs(hist[i])<Math.abs(hist[i-1])?1:0,
        macdAlign: (H1?hist[i]>0:hist[i]<0)?1:0,
        roc3: (C[i]-C[i-3])/atr*(H1?1:-1),
        roc5: (C[i]-C[i-5])/atr*(H1?1:-1),
        rangeB: (H[i]-L[i])/atr,
        hour:hr, dow:Math.floor(F[i]/86400+4)%7,
        gAdx: dirDI>a.adx?1:0,
        gDiw: spread>=spreadPrev?1:0,
      });
      break; // first matching nf only (matches live: BO loop breaks on first signal)
    }
  }
}
// prequential rolling features in strict time order
rawSigs.sort((x,y)=>x.t-y.t||x.asset-y.asset);
for (const s of rawSigs) {
  const arr = rollWR.get(s.asset)||[];
  const n30 = arr.slice(-30);
  s.aWR30 = n30.length>=10 ? n30.filter(Boolean).length/n30.length : 0.5;
  s.aN = Math.min(arr.length,30);
  const g = globalOut.slice(-200);
  s.gWR = g.length>=50 ? g.filter(Boolean).length/g.length : 0.5;
  arr.push(s.win); if(arr.length>60)arr.shift(); rollWR.set(s.asset,arr);
  globalOut.push(s.win); if(globalOut.length>400)globalOut.shift();
  sigs.push(s);
}
const tMin=sigs[0].t, tMax=sigs[sigs.length-1].t;
const out={ meta:{ created:new Date().toISOString(), assets:assetsUsed, n:sigs.length,
  days:+((tMax-tMin)/86400).toFixed(1), tMin, tMax, maxf:MAXF, note:'ungated wick-break, live-exact windowed ADX' }, sigs };
fs.writeFileSync(path.join(LOGS,'ml-signals.json'), JSON.stringify(out));
const w=sigs.filter(s=>s.win).length;
console.log(`extracted ${sigs.length} signals · ${assetsUsed} assets · ${out.meta.days}d · base WR ${(100*w/sigs.length).toFixed(2)}%`);
console.log(`OTC subset: ${sigs.filter(s=>s.otc).length} · ADX-gate pass: ${sigs.filter(s=>s.gAdx).length} · +DIwiden: ${sigs.filter(s=>s.gAdx&&s.gDiw).length}`);
