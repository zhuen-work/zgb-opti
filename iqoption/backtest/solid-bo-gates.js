// BO gate sweep (user 2026-07-05): on top of BO breakout-fade + ADX, test candidate filter gates. A gate only
// "helps" if OOS WR clears BE ~53.2% at usable volume AND cuts kills. OTC-20, 15d cache, IS/OOS 60/40.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const PAY = 0.885, MAXF = 4;
const wr = a => { const w=a.filter(Boolean).length,n=a.length; return {w,n,pct:n?100*w/n:0,ci:n?196*Math.sqrt(.25/n):0}; };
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
const sigs = []; let days=0, tMin=Infinity,tMax=-Infinity;
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw=D.bars[idS]; if(!raw||raw.length<300) continue;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  const atr=new Array(raw.length).fill(null); { let a=null; for(let i=1;i<raw.length;i++){const tr=Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1]));a=a==null?tr:(a*13+tr)/14;if(i>=14)atr[i]=a;} }
  const e12=emaArr(C,12),e26=emaArr(C,26),macd=C.map((_,i)=>e12[i]-e26[i]),sigL=emaArr(macd,9);
  const adxAt=i=>{ const s=Math.max(0,i-99); return wilderADX(H.slice(s,i+1),L.slice(s,i+1),C.slice(s,i+1)); };
  const bandsAt=t=>{ let up=null,lo=null; for(let k=2;k<=120&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  for (let i=125;i<raw.length-1;i++){
    if (F[i+1]!==F[i]+60||F[i]!==F[i-1]+60) continue;
    const oB=O[i],cB=C[i],nxt=C[i+1]; if(nxt===cB||!atr[i]) continue;
    const a=adxAt(i); if(!a) continue;
    const {up,lo}=bandsAt(F[i]);
    for(let nf=1;nf<=MAXF;nf++){ const oA=O[i-(nf+1)],cA=C[i-(nf+1)]; if(oA==null) break;
      let dir=null,band=null,wick=null;
      if(lo!=null&&cA<lo&&cA<oA&&cB<oB&&a.minusDI>a.adx){ let ok=true,lw=Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k],fl=L[i-k]; if(fc<fo){ok=false;break;} if(fl<lw)lw=fl;} if(ok&&cB<lw){dir='LOWER';band=lo;wick=lw;} }
      if(!dir&&up!=null&&cA>up&&cA>oA&&cB>oB&&a.plusDI>a.adx){ let ok=true,hw=-Infinity; for(let k=nf;k>=1;k--){const fo=O[i-k],fc=C[i-k],fh=H[i-k]; if(fc>fo){ok=false;break;} if(fh>hw)hw=fh;} if(ok&&cB>hw){dir='HIGHER';band=hw===-Infinity?up:up;wick=hw;} }
      if(!dir) continue;
      const win = dir==='HIGHER'? nxt>cB : nxt<cB;
      const at=atr[i]; const hourUTC=Math.floor((F[i]%86400)/3600);
      sigs.push({ t:F[i], dir, win, nf,
        bodyA: Math.abs(cA-oA)/at, bodyB: Math.abs(cB-oB)/at,
        adx:a.adx, diSpread:(dir==='HIGHER'?a.plusDI-a.minusDI:a.minusDI-a.plusDI),
        breakMag: Math.abs(cB-wick)/at,                    // how far close broke past the fade wick
        macdOk: dir==='HIGHER'?(macd[i]-sigL[i])>0:(macd[i]-sigL[i])<0,
        atrP: at/cB, hourUTC });
      tMin=Math.min(tMin,F[i]); tMax=Math.max(tMax,F[i]); break;   // one BO per candle
    }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
let sigsWL=[];
function replayWL(list){ sigsWL=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0,W=0,maxLS=0; const m=2.155;
  for(const s of sigsWL){ if(s.t<busy)continue; busy=s.t+120; tr++; const stake=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(s.win){W++;bal+=PAY*stake;streak=0;rung=0;bal0=bal;} else {bal-=stake;streak++;rung++;if(streak>maxLS)maxLS=streak;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal:bal.toFixed(2)}; }
function ev(name,pred){ const sel=sigs.filter(pred); const is=sel.filter(s=>s.t<SPLIT),oos=sel.filter(s=>s.t>=SPLIT);
  const ri=wr(is.map(s=>s.win)),ro=wr(oos.map(s=>s.win)),ra=wr(sel.map(s=>s.win)); const rep=replayWL(sel);
  const flag = (ro.n>=300 && ro.pct>=53.2 && ri.pct>=53.2) ? ' ★CLEARS BE' : '';
  console.log(`  ${name.padEnd(26)} ${String(ra.n).padStart(5)} (${(ra.n/days).toFixed(0).padStart(3)}/d) · all ${ra.pct.toFixed(1)}% · IS ${ri.pct.toFixed(1)}% (${ri.n}) · OOS ${ro.pct.toFixed(1)}% (${ro.n}) · kills ${rep.kills}${flag}`); }
console.log(`\n===== BO + ADX gate sweep · OTC-20 · ${days.toFixed(1)}d · ${sigs.length} BO signals · BE 53.2% =====\n`);
ev('BO+ADX (baseline)', ()=>true);
ev('+ bodyA>=1ATR', s=>s.bodyA>=1);
ev('+ bodyA>=1.5ATR', s=>s.bodyA>=1.5);
ev('+ bodyB<=0.5ATR', s=>s.bodyB<=0.5);
ev('+ bodyB<=0.3ATR', s=>s.bodyB<=0.3);
ev('+ nf==1 only', s=>s.nf===1);
ev('+ nf>=2', s=>s.nf>=2);
ev('+ breakMag>=0.2ATR', s=>s.breakMag>=0.2);
ev('+ breakMag>=0.5ATR', s=>s.breakMag>=0.5);
ev('+ breakMag<=0.1ATR', s=>s.breakMag<=0.1);
ev('+ ADX>=25', s=>s.adx>=25);
ev('+ ADX>=35', s=>s.adx>=35);
ev('+ ADX<=20', s=>s.adx<=20);
ev('+ DIspread>=10', s=>s.diSpread>=10);
ev('+ DIspread>=20', s=>s.diSpread>=20);
ev('+ MACD-align', s=>s.macdOk);
ev('+ MACD-against', s=>!s.macdOk);
ev('+ atrP>=median', s=>s.atrP>=0.0004);
ev('+ hour 0-8 UTC', s=>s.hourUTC<8);
ev('+ hour 8-16 UTC', s=>s.hourUTC>=8&&s.hourUTC<16);
ev('+ hour 16-24 UTC', s=>s.hourUTC>=16);
console.log('\n(★ = OOS & IS both >=53.2% BE at n>=300; anything else = no real edge)\n');
// combos (appended)
console.log("=== combos ===");
ev('bodyA>=1 + DIspread>=20', s=>s.bodyA>=1&&s.diSpread>=20);
ev('bodyA>=1 + ADX>=25', s=>s.bodyA>=1&&s.adx>=25);
ev('bodyA>=1 + breakMag>=0.2', s=>s.bodyA>=1&&s.breakMag>=0.2);
ev('bodyA>=1.5 + ADX>=25', s=>s.bodyA>=1.5&&s.adx>=25);
ev('bodyA>=1 + nf==1', s=>s.bodyA>=1&&s.nf===1);
