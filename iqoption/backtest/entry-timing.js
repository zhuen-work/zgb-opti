// Entry-timing test (2026-07-05, user): does entering LATER in the entry candle (shorter ride to the
// same candle-close expiry) beat entering at the open and riding the full 60s? Uses the 10s cache to
// price intra-candle. Signal = wick-break on 1-min candles (aggregated from 10s). Entry candle = next
// minute. For each entry offset k sec, entry price = price at :k, settle = candle close (:60), win in
// signal dir. Also a CONFIRM variant: enter at :30 only if first-30s already moved in signal dir.
// NOTE: relative WR across offsets is the signal; absolute WR is ungated wick-break (max n for tight CI).
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const OTC = new Set([2452,2451,2443,2415,2448,2265,1975,2149,2313,2319,1971,2300,2414,2416,2417,2431,2432,2436,2141,2298]);
const MAXF = 4, LOOK = 120;
const ci = n => n? 196*Math.sqrt(.25/n) : 0;
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+120; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(x.win){bal+=0.885*st;streak=0;rung=0;bal0=bal;}else{bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal}; }

// VALID offsets only: purchase deadline is :30 (need >=30s to the :60 expiry), so entering at :30+
// rolls to the NEXT candle's expiry (90s, a different bet). :20 = closest measurable proxy to user's :29.
const OFFSETS = [0, 10, 20];                    // seconds into the entry candle (all settle :60)
const R = {}; OFFSETS.forEach(o=>R['enter :'+String(o).padStart(2,'0')+' ride '+(60-o)+'s']=[]);
R['enter :10 CONFIRM (first-10s aligned)'] = [];
R['enter :20 CONFIRM (first-20s aligned)'] = [];
let days=0,tMin=Infinity,tMax=-Infinity;

for (const idS of Object.keys(bars)) {
  if (!OTC.has(Number(idS))) continue;
  const raw = bars[idS]; if(!raw||raw.length<600) continue;
  // index 10s bars by ts; build 1-min OHLC aligned to :00
  const b10 = new Map(); for(const b of raw) b10.set(b[0], b);
  const minT0 = Math.floor(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60;
  const MIN = new Map();  // minute_ts -> {o,h,l,c}
  for (let t=minT0; t<=minT1; t+=60){ let o=null,h=-Infinity,l=Infinity,c=null,ok=true;
    for(let s=0;s<60;s+=10){ const bb=b10.get(t+s); if(!bb){ok=false;break;} if(o==null)o=bb[1]; if(bb[2]>h)h=bb[2]; if(bb[3]<l)l=bb[3]; c=bb[4]; }
    if(ok) MIN.set(t,{o,h,l,c}); }
  const mins = [...MIN.keys()].sort((a,b)=>a-b);
  days=Math.max(days,(mins[mins.length-1]-mins[0])/86400);
  const H=f=>{const m=MIN.get(f);return m?m.h:null;}, L=f=>{const m=MIN.get(f);return m?m.l:null;};
  const O=f=>{const m=MIN.get(f);return m?m.o:null;}, C=f=>{const m=MIN.get(f);return m?m.c:null;};
  const fcbAt=t=>{ let up=null,lo=null; for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60,a=MIN.get(j),a1=MIN.get(j-60),a2=MIN.get(j-120),p1=MIN.get(j+60),p2=MIN.get(j+120); if(!a||!a1||!a2||!p1||!p2)continue; if(up==null&&a.h>a1.h&&a.h>a2.h&&a.h>p1.h&&a.h>p2.h)up=a.h; if(lo==null&&a.l<a1.l&&a.l<a2.l&&a.l<p1.l&&a.l<p2.l)lo=a.l; } return {up,lo}; };
  for (const t of mins){
    if(!MIN.has(t-60)||!MIN.has(t+60)) continue;
    const oB=O(t),cB=C(t); if(oB==null) continue;
    const {up,lo}=fcbAt(t); if(up==null&&lo==null) continue;
    let dir=null;
    for(let nf=1;nf<=MAXF;nf++){ const fA=t-(nf+1)*60, oA=O(fA), cA=C(fA); if(oA==null) break;
      if(lo!=null&&cA<lo&&cA<oA&&cB<oB){ let ok=true,w=Infinity; for(let k=nf;k>=1;k--){const fo=O(t-k*60),fc=C(t-k*60),fl=L(t-k*60); if(fo==null||fc<fo){ok=false;break;} if(fl<w)w=fl;} if(ok&&cB<w){dir='LOWER';break;} }
      if(up!=null&&cA>up&&cA>oA&&cB>oB){ let ok=true,w=-Infinity; for(let k=nf;k>=1;k--){const fo=O(t-k*60),fc=C(t-k*60),fh=H(t-k*60); if(fo==null||fc>fo){ok=false;break;} if(fh>w)w=fh;} if(ok&&cB>w){dir='HIGHER';break;} }
    }
    if(!dir) continue;
    const H1 = dir==='HIGHER';
    const et = t+60;                              // entry candle start (aligned :00)
    // intra-candle prices via 10s bars: price at :k = close of the 10s bar ENDING at :k (bar starting :k-10); :00 = entry open
    const priceAt=k=> k===0 ? (b10.get(et)?b10.get(et)[1]:null) : (b10.get(et+k-10)?b10.get(et+k-10)[4]:null);
    const settle = b10.get(et+50)?b10.get(et+50)[4]:null;   // :60 close
    if(settle==null) continue;
    const open0 = priceAt(0);
    for(const off of OFFSETS){ const ep=priceAt(off); if(ep==null||settle===ep) continue;
      const win = H1 ? (settle>ep?1:0) : (settle<ep?1:0);
      R['enter :'+String(off).padStart(2,'0')+' ride '+(60-off)+'s'].push({t,win}); }
    // CONFIRM variants (valid: enter <=:20 after the first part confirms the signal dir, ride to :60)
    for(const cf of [10,20]){ const pc=priceAt(cf); if(open0!=null&&pc!=null&&settle!==pc){ const fd = pc>open0?'HIGHER':pc<open0?'LOWER':null;
      if(fd===dir){ const win=H1?(settle>pc?1:0):(settle<pc?1:0); R['enter :'+cf+' CONFIRM (first-'+cf+'s aligned)'].push({t,win}); } } }
    tMin=Math.min(tMin,t); tMax=Math.max(tMax,t);
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
console.log(`\n===== ENTRY-TIMING · OTC-10 · ${days.toFixed(1)}d (10s data) · wick-break signals · BE 53.10% =====\n`);
console.log('  entry                                WR ±CI (n)              IS% / OOS%     kills/1000tr');
for(const [name,list] of Object.entries(R)){
  if(!list.length){console.log('  '+name.padEnd(36)+' 0'); continue;}
  const w=list.filter(s=>s.win).length,n=list.length,pct=100*w/n;
  const is=list.filter(s=>s.t<SPLIT),oos=list.filter(s=>s.t>=SPLIT);
  const ip=100*is.filter(s=>s.win).length/Math.max(is.length,1), op=100*oos.filter(s=>s.win).length/Math.max(oos.length,1);
  const rep=replay(list); const kp=rep.tr?1000*rep.kills/rep.tr:0;
  console.log('  '+name.padEnd(36)+' '+pct.toFixed(2)+'% ±'+ci(n).toFixed(2)+' ('+String(n).padStart(4)+')     '+ip.toFixed(1)+' / '+op.toFixed(1)+'      '+kp.toFixed(1));
}
console.log('\n(:00 = current full-60s ride. later offsets = shorter ride to same candle-close expiry. relative WR is the signal.)\n');
