// Deep-dive: "bet the first-20s move, ignore signal" = 51.3% (2026-07-05, user). Decompose + stress:
//  (1) IS vs OOS (real edge shows in BOTH halves)  (2) per-asset (one asset driving it, or broad?)
//  (3) decompose: agree-subset (early == signal) vs DISAGREE-subset (early != signal → bet early = AGAINST signal)
//  (4) by first-20s move strength  (5) L7 kills  (6) first-10s version.  BE 53.10% @88.5%.
const fs = require('fs'), path = require('path');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'logs', 'solid-candles-10s.json'), 'utf8'));
const bars = D.bars || D;
const NAMES = {2452:'OpenAI',2451:'Anthropic',2443:'SpaceX',2415:'Coffee',2448:'HYPE',2265:'TRUMP',1975:'SHIB',2149:'DOT',2313:'PLTR',2319:'MAG7',1971:'SP500',2300:'USDMXN',2414:'Cocoa',2416:'Cotton',2417:'Sugar',2431:'USDSAR',2432:'USDMYR',2436:'USDPHP',2141:'JUP',2298:'USDBRL'};
const OTC = new Set(Object.keys(NAMES).map(Number));
const MAXF=4, LOOK=120, BE=53.10;
const ci = n => n? 196*Math.sqrt(.25/n) : 0;
function replay(list){ const s=list.slice().sort((a,b)=>a.t-b.t); let busy=0,streak=0,kills=0,tr=0,bal=1,bal0=1,rung=0; const m=2.155;
  for(const x of s){ if(x.t<busy)continue; busy=x.t+120; tr++; const st=Math.min(bal,0.005476*bal0*Math.pow(m,rung));
    if(x.win){bal+=0.885*st;streak=0;rung=0;bal0=bal;}else{bal-=st;streak++;rung++;if(streak>=6){kills++;streak=0;rung=0;bal0=bal;}} }
  return {tr,kills,bal}; }
const all=[], byAsset={}, agree=[], disagree=[], strMv=[], all10=[];
let tMin=Infinity,tMax=-Infinity;
for (const idS of Object.keys(bars)) {
  const id=Number(idS); if (!OTC.has(id)) continue;
  const raw = bars[idS]; if(!raw||raw.length<600) continue;
  const b10 = new Map(); for(const b of raw) b10.set(b[0], b);
  const minT0 = Math.floor(raw[0][0]/60)*60, minT1 = Math.floor(raw[raw.length-1][0]/60)*60;
  const MIN=new Map();
  for (let t=minT0; t<=minT1; t+=60){ let o=null,h=-Infinity,l=Infinity,c=null,ok=true;
    for(let s=0;s<60;s+=10){ const bb=b10.get(t+s); if(!bb){ok=false;break;} if(o==null)o=bb[1]; if(bb[2]>h)h=bb[2]; if(bb[3]<l)l=bb[3]; c=bb[4]; }
    if(ok) MIN.set(t,{o,h,l,c}); }
  const priceAt=(et,k)=> k===0 ? (b10.get(et)?b10.get(et)[1]:null) : (b10.get(et+k-10)?b10.get(et+k-10)[4]:null);
  const settleOf=et=> b10.get(et+50)?b10.get(et+50)[4]:null;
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
    const et=t+60, p0=priceAt(et,0), st=settleOf(et); if(p0==null||st==null) continue;
    const p20=priceAt(et,20);
    if(p20!=null&&p20!==p0&&st!==p20){ const early=p20>p0?'HIGHER':'LOWER';
      const win = early==='HIGHER'?(st>p20?1:0):(st<p20?1:0);
      const rec={t,win}; all.push(rec); (byAsset[id]=byAsset[id]||[]).push(win);
      (early===dir?agree:disagree).push(rec);
      strMv.push({mv:Math.abs(p20-p0), win});
      tMin=Math.min(tMin,t); tMax=Math.max(tMax,t);
    }
    const p10=priceAt(et,10);
    if(p10!=null&&p10!==p0&&st!==p10){ const e=p10>p0?'HIGHER':'LOWER'; all10.push({t,win:e==='HIGHER'?(st>p10?1:0):(st<p10?1:0)}); }
  }
}
const SPLIT=tMin+(tMax-tMin)*0.6;
const stat=list=>{ const w=list.filter(s=>s.win).length,n=list.length,p=n?100*w/n:0;
  const is=list.filter(s=>s.t<SPLIT),oos=list.filter(s=>s.t>=SPLIT);
  const ip=is.length?100*is.filter(s=>s.win).length/is.length:0, op=oos.length?100*oos.filter(s=>s.win).length/oos.length:0;
  return {p,n,ci:ci(n),ip,op,isn:is.length,osn:oos.length}; };
const show=(name,list)=>{ const s=stat(list); const r=replay(list); const kp=r.tr?1000*r.kills/r.tr:0;
  console.log(`  ${name.padEnd(30)} ${s.p.toFixed(2)}% ±${s.ci.toFixed(2)} (n=${String(s.n).padStart(4)})  IS ${s.ip.toFixed(1)}/OOS ${s.op.toFixed(1)}  kills/1000 ${kp.toFixed(1)}  ${s.p>=BE?'★BE':'FAILS '+(s.p-BE).toFixed(1)}`); };
console.log(`\n===== "BET FIRST-20s MOVE (ignore signal)" DEEP-DIVE · OTC-10 · 7d · BE ${BE}% =====\n`);
show('ALL (first-20s move)', all);
show('  first-10s version', all10);
console.log('\n--- decomposition ---');
show('AGREE subset (early==signal)', agree);
show('DISAGREE (early!=sig→vs signal)', disagree);
console.log('\n--- by first-20s move STRENGTH (quartiles) ---');
const sm=strMv.slice().sort((a,b)=>a.mv-b.mv); const q=[.25,.5,.75].map(x=>sm[Math.floor(sm.length*x)].mv);
const B=[[],[],[],[]]; for(const x of strMv){ const i=x.mv<=q[0]?0:x.mv<=q[1]?1:x.mv<=q[2]?2:3; B[i].push({t:0,win:x.win}); }
['weakest 25%','25-50%','50-75%','strongest 25%'].forEach((lab,i)=>{ const w=B[i].filter(s=>s.win).length,n=B[i].length; console.log(`  ${lab.padEnd(30)} ${(100*w/n).toFixed(2)}% ±${ci(n).toFixed(2)} (n=${n})`); });
console.log('\n--- per-asset (n>=80) ---');
Object.entries(byAsset).map(([id,a])=>({id,name:NAMES[id],w:a.filter(Boolean).length,n:a.length,p:100*a.filter(Boolean).length/a.length}))
  .filter(x=>x.n>=80).sort((a,b)=>b.p-a.p)
  .forEach(x=>console.log(`  ${(x.name||x.id).padEnd(12)} ${x.p.toFixed(1)}% ±${ci(x.n).toFixed(1)} (n=${x.n})${x.p>=BE?' ★':''}`));
console.log('');
