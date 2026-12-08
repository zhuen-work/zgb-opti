// PARITY TEST — the live rfFeatures() in autotrader.js must produce EXACTLY the seed script's features
// on identical candles, or the seeded mu/sd normalization is garbage. Extracts the shipped function source,
// evals it in a harness with cache-built mock state, and diffs every feature on ~200 signals.
const fs = require('fs'), path = require('path');
const src = fs.readFileSync(path.join(__dirname, '..', 'src', 'autotrader.js'), 'utf8');
const m = src.match(/function rfFeatures\(s, A, runLen\) \{[\s\S]*?\n  \}/);
if (!m) { console.error('rfFeatures not found in autotrader.js'); process.exit(1); }
const rfFeatures = eval('(' + m[0].replace(/^function rfFeatures/, 'function') + ')');

const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const FEATS = ['runLen','runMoveAtr','lastBodyR','runBodyAvgR','wickAgainst','accel','zClose','cv20','trendAlign','dir','roc5','hourSin','hourCos','prevOppLen','samecol240'];

// seed-side feature computation (copied verbatim from rf-ml-seed.js structure)
function seedFeatures(M, i, run, opp, atr, body30, sma10, sma20, sd20, sc240) {
  const col = Math.sign(M[i].c - M[i].o);
  const first = M[i-run+1], last = M[i];
  const lb = Math.abs(last.c-last.o), fb = Math.abs(first.c-first.o);
  const wick = col>0 ? last.h-Math.max(last.o,last.c) : Math.min(last.o,last.c)-last.l;
  const hr = (M[i].t%86400)/3600;
  let rba = 0; for (let k=i-run+1;k<=i;k++) rba += Math.abs(M[k].c-M[k].o); rba = rba/run/body30;
  return { runLen:Math.min(run,8), runMoveAtr:Math.abs(last.c-first.o)/atr, lastBodyR:lb/body30, runBodyAvgR:rba,
    wickAgainst:lb>0?wick/lb:0, accel:fb>0?Math.min(lb/fb,5):1, zClose:(last.c-sma20)/sd20*(col>0?1:-1),
    cv20:sd20/sma20*10000, trendAlign:(sma10-sma20)/atr*(col>0?1:-1), dir:col,
    roc5:i>=5?(last.c-M[i-5].c)/atr*(col>0?1:-1):0, hourSin:Math.sin(2*Math.PI*hr/24), hourCos:Math.cos(2*Math.PI*hr/24),
    prevOppLen:Math.min(opp,6), samecol240:sc240 };
}

const idS = '2452'; // OpenAI
const raw = bars[idS]; const b10 = new Map(); for (const b of raw) b10.set(b[0], b);
const minT0 = Math.ceil(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60-60;
const M = [];
for (let t=minT0;t<=minT1;t+=60){ const f=b10.get(t),l=b10.get(t+50); if(!f||!l) continue;
  let h=-Infinity,lo=Infinity; for(let k=0;k<60;k+=10){const b=b10.get(t+k); if(b){h=Math.max(h,b[2]);lo=Math.min(lo,b[3]);}}
  M.push({t,o:f[1],h,l:lo,c:l[4]}); }

let tested=0, mismatches=0;
for (let i=300; i<M.length-1 && tested<200; i++) {
  if (M[i+1].t !== M[i].t+60) continue;
  let col=null, run=0;
  for (let k=i;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c)break; if(col==null)col=c; if(c!==col)break; run++; }
  if (run<3) continue;
  let opp=0; for(let k=i-run;k>=0;k--){ const c=Math.sign(M[k].c-M[k].o); if(!c||c===col)break; opp++; }
  // seed indicators ending at i — TR uses M-adjacent candles like the seed (gaps ignored)
  let atr=0,ok=true; for(let k=i-13;k<=i;k++){ if(k<1){ok=false;break;} atr+=Math.max(M[k].h-M[k].l,Math.abs(M[k].h-M[k-1].c),Math.abs(M[k].l-M[k-1].c)); }
  if(!ok) continue; atr/=14;
  let b30=0; for(let k=i-29;k<=i;k++) b30+=Math.abs(M[k].c-M[k].o); b30/=30;
  let s10=0; for(let k=i-9;k<=i;k++)s10+=M[k].c; s10/=10;
  let s20=0; for(let k=i-19;k<=i;k++)s20+=M[k].c; s20/=20;
  let v20=0; for(let k=i-19;k<=i;k++){const d=M[k].c-s20;v20+=d*d;} const sd=Math.sqrt(v20/20);
  let same=0,cnt=0; for(let k=i;k>=1&&cnt<240;k--){ const a=Math.sign(M[k-1].c-M[k-1].o),c2=Math.sign(M[k].c-M[k].o); if(!a||!c2)continue; cnt++; if(a===c2)same++; }
  if(cnt<240||!atr||!b30||!sd) continue;
  const exp = seedFeatures(M,i,run,opp,atr,b30,s10,s20,sd,same/cnt);
  // build live-shaped mock: window of candles up to i (like getSortedArrays + opensByFrom)
  const win = M.slice(0, i+1).slice(-600);
  const mockS = { opensByFrom: new Map(win.map(c=>[c.t,c.o])) };
  const mockA = { allHL:true, froms:win.map(c=>c.t), closes:win.map(c=>c.c), highs:win.map(c=>c.h), lows:win.map(c=>c.l) };
  const got = rfFeatures(mockS, mockA, 3);
  tested++;
  if (!got) { console.log(`i=${i}: live returned null, seed returned features`); mismatches++; continue; }
  for (const f of FEATS) {
    if (Math.abs(got[f]-exp[f]) > 1e-9) { mismatches++; console.log(`i=${i} ${f}: live ${got[f]} vs seed ${exp[f]}`); break; }
  }
}
console.log(`\nparity: ${tested} signals tested, ${mismatches} mismatches ${mismatches===0?'✓ EXACT MATCH':'✗ FIX REQUIRED'}`);
