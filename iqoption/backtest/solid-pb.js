// PB pullback rule quick backtest (user 2026-07-04): prev trend candle + shallow opposite fade (fade close
// doesn't pass 50% of prev body) → enter WITH trend next candle. + ADX DI gate (as live). vs BO wick-break.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles.json'), 'utf8'));
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const wr = a => { const w = a.filter(Boolean).length, n = a.length; return { w, n, pct: n ? 100 * w / n : 0, ci: n ? 196 * Math.sqrt(.25 / n) : 0 }; };
function wilderADX(H, L, C, P=14) { const n=H.length; if(n<2*P+1) return null; let trS=0,pS=0,mS=0;
  const tr=i=>Math.max(H[i]-L[i],Math.abs(H[i]-C[i-1]),Math.abs(L[i]-C[i-1]));
  const pdm=i=>(H[i]-H[i-1]>L[i-1]-L[i]&&H[i]-H[i-1]>0)?H[i]-H[i-1]:0;
  const mdm=i=>(L[i-1]-L[i]>H[i]-H[i-1]&&L[i-1]-L[i]>0)?L[i-1]-L[i]:0;
  for(let i=1;i<=P;i++){trS+=tr(i);pS+=pdm(i);mS+=mdm(i);}
  let adx=null,dxSum=0,dxN=0,pdi=0,mdi=0;
  for(let i=P+1;i<n;i++){trS=trS-trS/P+tr(i);pS=pS-pS/P+pdm(i);mS=mS-mS/P+mdm(i);pdi=trS?100*pS/trS:0;mdi=trS?100*mS/trS:0;const dx=(pdi+mdi)?100*Math.abs(pdi-mdi)/(pdi+mdi):0;if(adx==null){dxSum+=dx;dxN++;if(dxN===P)adx=dxSum/P;}else adx=(adx*(P-1)+dx)/P;}
  return adx==null?null:{adx,plusDI:pdi,minusDI:mdi};
}
const V = { pb:{is:[],oos:[]}, pbADX:{is:[],oos:[]} };
let days=0;
for (const idS of Object.keys(D.bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw = D.bars[idS]; if (!raw || raw.length < 300) continue;
  const F=raw.map(b=>b[0]),O=raw.map(b=>b[1]),H=raw.map(b=>b[2]),L=raw.map(b=>b[3]),C=raw.map(b=>b[4]);
  days=Math.max(days,(F[F.length-1]-F[0])/86400);
  const split=F[0]+(F[F.length-1]-F[0])*0.6;
  for (let i=120;i<raw.length-1;i++){
    if (F[i+1]!==F[i]+60 || F[i]!==F[i-1]+60) continue;
    const oB=O[i],cB=C[i],oP=O[i-1],cP=C[i-1]; const mid=(oP+cP)/2;
    const nxt=C[i+1]; if(nxt===cB) continue;
    let dir=null;
    if (cP>oP && cB<oB && cB>=mid) dir='HIGHER';           // prev green, shallow red fade
    else if (cP<oP && cB>oB && cB<=mid) dir='LOWER';        // prev red, shallow green fade
    if(!dir) continue;
    const win = dir==='HIGHER'? nxt>cB : nxt<cB;
    const bk = F[i]>=split?'oos':'is';
    V.pb[bk].push(win);
    // ADX gate
    const s=Math.max(0,i-99); const hi=H.slice(s,i+1),lo=L.slice(s,i+1),cl=C.slice(s,i+1);
    const a=wilderADX(hi,lo,cl); if(a){ const pass=dir==='HIGHER'?a.plusDI>a.adx:a.minusDI>a.adx; if(pass) V.pbADX[bk].push(win); }
  }
}
console.log(`\n=== PB pullback rule · OTC-20 · ${days.toFixed(1)}d · BE ~53.2% ===`);
for (const [k,v] of Object.entries(V)) { const ri=wr(v.is),ro=wr(v.oos),ra=wr([...v.is,...v.oos]);
  console.log(`  ${k==='pb'?'PB (no gate)   ':'PB + ADX gate  '} all ${ra.pct.toFixed(1).padStart(5)}% ±${ra.ci.toFixed(1)} (${String(ra.n).padStart(5)}, ${(ra.n/days).toFixed(0)}/d) · IS ${ri.pct.toFixed(1)}% (${ri.n}) · OOS ${ro.pct.toFixed(1)}% (${ro.n})`); }
console.log('');
