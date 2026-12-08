// Intra-candle predictability (2026-07-05, user): does the first 10-20s of a candle predict the
// direction of the REMAINDER (to the :60 expiry)? Tests, on EVERY candle (no signal filter, max n):
//   MOMENTUM : bet the early move CONTINUES  → win = sign(settle - p_k) == sign(p_k - p0)
//   REVERSION: bet the early move REVERSES    → 1 - momentum
// Bucketed by early-move STRENGTH (does a bigger first move predict better?). Also combined with the
// wick-break signal: signal-dir + early-move-agrees vs disagrees. Entry at :k valid (<=:20, deadline :30).
// BE 53.10% @88.5%. Tight CI (~±0.3pp at n~100k).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const MAXF=4, LOOK=120, BE=53.10;
const ci = n => n? 196*Math.sqrt(.25/n) : 0;
const wrline = (name,arr)=>{ const w=arr.filter(Boolean).length,n=arr.length,p=n?100*w/n:0;
  return `${name.padEnd(34)} ${p.toFixed(2)}% ±${ci(n).toFixed(2)} (n=${n})  ${p>=BE?'★CLEARS BE':p<=100-BE?'★ FADE clears':''}`; };

// pure intra-candle
const mom={10:[],20:[]}, momByStr={10:[[],[],[],[]],20:[[],[],[],[]]};
// signal-conditioned
const sigAgree10=[], sigDisagree10=[], sigAgree20=[], sigDisagree20=[], sigEarlyMove20=[];
let strThr={10:[],20:[]}; // collect |firstmove|/settleRange to set buckets

for (const idS of Object.keys(bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw = bars[idS]; if(!raw||raw.length<600) continue;
  const b10 = new Map(); for(const b of raw) b10.set(b[0], b);
  const minT0 = Math.floor(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60;
  const MIN=new Map();
  for (let t=minT0; t<=minT1; t+=60){ let o=null,h=-Infinity,l=Infinity,c=null,ok=true;
    for(let s=0;s<60;s+=10){ const bb=b10.get(t+s); if(!bb){ok=false;break;} if(o==null)o=bb[1]; if(bb[2]>h)h=bb[2]; if(bb[3]<l)l=bb[3]; c=bb[4]; }
    if(ok) MIN.set(t,{o,h,l,c}); }
  const priceAt=(et,k)=> k===0 ? (b10.get(et)?b10.get(et)[1]:null) : (b10.get(et+k-10)?b10.get(et+k-10)[4]:null);
  const settleOf=et=> b10.get(et+50)?b10.get(et+50)[4]:null;
  // pass 1: pure intra-candle predictability on every candle
  for (const [t] of MIN){ const p0=priceAt(t,0), st=settleOf(t); if(p0==null||st==null) continue;
    for(const k of [10,20]){ const pk=priceAt(t,k); if(pk==null||pk===p0||st===pk) continue;
      const d1=Math.sign(pk-p0), win = Math.sign(st-pk)===d1 ? 1:0; mom[k].push(win);
      strThr[k].push(Math.abs(pk-p0)); } }
  // pass 2: wick-break signal-conditioned (need fractal + fade geometry)
  const H=f=>{const m=MIN.get(f);return m?m.h:null;},L=f=>{const m=MIN.get(f);return m?m.l:null;},O=f=>{const m=MIN.get(f);return m?m.o:null;},C=f=>{const m=MIN.get(f);return m?m.c:null;};
  const fcbAt=t=>{ let up=null,lo=null; for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60,a=MIN.get(j),a1=MIN.get(j-60),a2=MIN.get(j-120),p1=MIN.get(j+60),p2=MIN.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a.h>a1.h&&a.h>a2.h&&a.h>p1.h&&a.h>p2.h)up=a.h; if(lo==null&&a.l<a1.l&&a.l<a2.l&&a.l<p1.l&&a.l<p2.l)lo=a.l; } return {up,lo}; };
  for (const [t] of MIN){ if(!MIN.has(t-60)||!MIN.has(t+60)) continue;
    const oB=O(t),cB=C(t); const {up,lo}=fcbAt(t); if(up==null&&lo==null) continue;
    let dir=null;
    for(let nf=1;nf<=MAXF;nf++){ const fA=t-(nf+1)*60,oA=O(fA),cA=C(fA); if(oA==null)break;
      if(lo!=null&&cA<lo&&cA<oA&&cB<oB){ let ok=true,w=Infinity; for(let k=nf;k>=1;k--){const fo=O(t-k*60),fc=C(t-k*60),fl=L(t-k*60); if(fo==null||fc<fo){ok=false;break;} if(fl<w)w=fl;} if(ok&&cB<w){dir='LOWER';break;} }
      if(up!=null&&cA>up&&cA>oA&&cB>oB){ let ok=true,w=-Infinity; for(let k=nf;k>=1;k--){const fo=O(t-k*60),fc=C(t-k*60),fh=H(t-k*60); if(fo==null||fc>fo){ok=false;break;} if(fh>w)w=fh;} if(ok&&cB>w){dir='HIGHER';break;} }
    }
    if(!dir) continue;
    const H1=dir==='HIGHER', et=t+60, p0=priceAt(et,0), st=settleOf(et); if(p0==null||st==null) continue;
    for(const k of [10,20]){ const pk=priceAt(et,k); if(pk==null||pk===p0||st===pk) continue;
      const early = pk>p0?'HIGHER':'LOWER';
      const winSig = H1?(st>pk?1:0):(st<pk?1:0);   // bet SIGNAL dir, entered at :k
      const agree = early===dir;
      if(k===10){ (agree?sigAgree10:sigDisagree10).push(winSig); }
      else { (agree?sigAgree20:sigDisagree20).push(winSig);
        const winEarly = early==='HIGHER'?(st>pk?1:0):(st<pk?1:0); sigEarlyMove20.push(winEarly); }  // bet EARLY move dir (ignore signal)
    }
  }
}
// strength buckets (quartiles of |first move|)
function buckets(k){ const s=strThr[k].slice().sort((a,b)=>a-b); return [s[Math.floor(s.length*0.25)],s[Math.floor(s.length*0.5)],s[Math.floor(s.length*0.75)]]; }
console.log(`\n===== INTRA-CANDLE PREDICTABILITY · OTC-10 · 10s data · BE ${BE}% =====\n`);
console.log('--- pure: does first Ns predict the remainder? (every candle) ---');
console.log('  '+wrline('MOMENTUM first-10s continues', mom[10]));
console.log('  '+wrline('  (REVERSION = fade first-10s)', mom[10].map(x=>1-x)));
console.log('  '+wrline('MOMENTUM first-20s continues', mom[20]));
console.log('  '+wrline('  (REVERSION = fade first-20s)', mom[20].map(x=>1-x)));
console.log('\n--- does a STRONGER first-20s move predict better? (momentum WR by |move| quartile) ---');
{ const qb=buckets(20); const Q=[[],[],[],[]];
  // recompute per-candle strength-tagged momentum
  for (const idS of Object.keys(bars)){ if(!OTC.has(Number(idS)))continue; const raw=bars[idS]; if(!raw||raw.length<600)continue;
    const b10=new Map(); for(const b of raw)b10.set(b[0],b); const t0=Math.floor(raw[0][0]/60)*60,t1=Math.floor(raw[raw.length-1][0]/60)*60;
    const pA=(et,k)=>k===0?(b10.get(et)?b10.get(et)[1]:null):(b10.get(et+k-10)?b10.get(et+k-10)[4]:null); const so=et=>b10.get(et+50)?b10.get(et+50)[4]:null;
    for(let t=t0;t<=t1;t+=60){ const p0=pA(t,0),p20=pA(t,20),st=so(t); if(p0==null||p20==null||st==null||p20===p0||st===p20)continue;
      const mv=Math.abs(p20-p0), d1=Math.sign(p20-p0), win=Math.sign(st-p20)===d1?1:0;
      const qi = mv<=qb[0]?0:mv<=qb[1]?1:mv<=qb[2]?2:3; Q[qi].push(win); } }
  ['weakest 25%','25-50%','50-75%','strongest 25%'].forEach((lab,i)=>console.log('  '+wrline('  '+lab, Q[i])));
}
console.log('\n--- combined with wick-break signal (enter at :k, bet SIGNAL dir) ---');
console.log('  '+wrline('first-10s AGREES w/ signal', sigAgree10));
console.log('  '+wrline('first-10s DISAGREES', sigDisagree10));
console.log('  '+wrline('first-20s AGREES w/ signal', sigAgree20));
console.log('  '+wrline('first-20s DISAGREES', sigDisagree20));
console.log('  '+wrline('bet FIRST-20s move (ignore signal)', sigEarlyMove20));
console.log('');
