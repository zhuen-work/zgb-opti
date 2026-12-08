// Is FADE-REVERSAL actually better? (2026-07-05, user). Stress-test the 50.3% ungated row:
//  (1) 95% CI on the WR — is it distinguishable from 50%?  (2) IS vs OOS stability — real edge shows IN-sample.
//  (3) does it survive the live ADX+DI-widen gates (evaluated for the REVERSAL trade direction)?
//  (4) per-day win consistency.  BE = 53.10% @88.5%. A martingale on any WR < BE loses over time.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const PAY=0.885, MAXF=4, LOOK=120, WARM=100, LB=3, BE=53.10;
const ci = n => n? 196*Math.sqrt(.25/n) : 0;   // 95% half-width in pct-points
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
const REV_ungated=[], REV_gated=[];  // reversal = enter AGAINST breakout after fades
let days=0,tMin=Infinity,tMax=-Infinity; const byDay={};
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw=D.bars[idS]; if(!raw||raw.length<400) continue;
  const M=new Map(); for(const b of raw) M.set(b[0],b);
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  const idx=new Map(); F.forEach((f,i)=>idx.set(f,i));
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  const adxAtFrame=endF=>{ const ei=idx.get(endF); if(ei==null||ei<WARM-1) return null; const hi=[],lo=[],cl=[]; for(let k=WARM-1;k>=0;k--){const j=ei-k; hi.push(H[j]);lo.push(L[j]);cl.push(C[j]);} return wilderADX(hi,lo,cl,14); };
  const fcbAt=t=>{ let up=null,lo=null; for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60,a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a[2]>a1[2]&&a[2]>a2[2]&&a[2]>p1[2]&&a[2]>p2[2])up=a[2]; if(lo==null&&a[3]<a1[3]&&a[3]<a2[3]&&a[3]<p1[3]&&a[3]<p2[3])lo=a[3]; } return {up,lo}; };
  for (let j=126;j<raw.length-1;j++){
    if (F[j+1]!==F[j]+60 || F[j]!==F[j-1]+60) continue;
    const {up,lo}=fcbAt(F[j]); if(up==null&&lo==null) continue;
    for(let nf=1;nf<=MAXF;nf++){ const bi=j-nf; const oBk=O[bi],cBk=C[bi]; if(oBk==null) break;
      let bdir=null;
      if(lo!=null&&cBk<lo&&cBk<oBk){ let ok=true; for(let k=1;k<=nf;k++){const fo=O[bi+k],fc=C[bi+k]; if(fo==null||fc==null||fc<fo){ok=false;break;}} if(ok)bdir='LOWER'; }
      if(!bdir&&up!=null&&cBk>up&&cBk>oBk){ let ok=true; for(let k=1;k<=nf;k++){const fo=O[bi+k],fc=C[bi+k]; if(fo==null||fc==null||fc>fo){ok=false;break;}} if(ok)bdir='HIGHER'; }
      if(!bdir) continue;
      // REVERSAL trade dir = opposite the breakout
      const tradeHigher = bdir==='LOWER';   // breakout down → reversal bets up
      const cJ=C[j], cJ1=C[j+1]; if(cJ1===cJ){ break; }
      const win = tradeHigher ? (cJ1>cJ?1:0) : (cJ1<cJ?1:0);
      REV_ungated.push({t:F[j],win});
      const d=Math.floor(F[j]/86400); (byDay[d]=byDay[d]||[]).push(win);
      // gate for the REVERSAL direction
      const a=adxAtFrame(F[j]); if(a){ const ap=adxAtFrame(F[j]-LB*60);
        const dirDI=tradeHigher?a.plusDI:a.minusDI, oppDI=tradeHigher?a.minusDI:a.plusDI;
        const adxOk=dirDI>a.adx; let diwOk=false; if(ap){ const sp=dirDI-oppDI, spP=tradeHigher?ap.plusDI-ap.minusDI:ap.minusDI-ap.plusDI; diwOk=sp>=spP; }
        if(adxOk&&diwOk) REV_gated.push({t:F[j],win});
      }
      tMin=Math.min(tMin,F[j]); tMax=Math.max(tMax,F[j]);
      break;
    }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
function rep(name,list){ const w=list.filter(s=>s.win).length,n=list.length,pct=100*w/n;
  const is=list.filter(s=>s.t<SPLIT),oos=list.filter(s=>s.t>=SPLIT);
  const ip=100*is.filter(s=>s.win).length/is.length, op=100*oos.filter(s=>s.win).length/oos.length;
  const r=replay(list); const kp=r.tr?1000*r.kills/r.tr:0;
  console.log(`  ${name.padEnd(26)} WR ${pct.toFixed(2)}% ±${ci(n).toFixed(2)} (n=${n})  IS ${ip.toFixed(2)}% / OOS ${op.toFixed(2)}%  · kills/1000tr ${kp.toFixed(1)}  · vs BE ${BE}: ${pct>=BE?'CLEARS':'FAILS ('+(pct-BE).toFixed(2)+'pp)'}`);
}
console.log(`\n===== FADE-REVERSAL stress-test · OTC-20 · ${days.toFixed(1)}d · BE ${BE}% =====\n`);
rep('reversal UNGATED', REV_ungated);
rep('reversal +ADX+DIwiden', REV_gated);
const dwr=Object.values(byDay).filter(a=>a.length>=20).map(a=>100*a.filter(Boolean).length/a.length);
const up=dwr.filter(x=>x>=BE).length;
console.log(`\n  per-day WR (ungated, days w/ >=20 sigs): ${dwr.length} days · ${up} cleared BE ${BE}% (${(100*up/dwr.length).toFixed(0)}%) · median ${dwr.sort((a,b)=>a-b)[Math.floor(dwr.length/2)].toFixed(1)}%`);
console.log(`\n  NOTE: any WR < BE ${BE}% is negative-EV — a martingale only DELAYS the loss (bigger cascades, then kill@6).\n`);
