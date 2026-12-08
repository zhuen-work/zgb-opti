// RESEARCH: does the seq ordering (seq2 best, seq1 worst) hold at L6 depth? Same-asset immediate ladder per 10x20 loss,
// L5 = 4 recovery legs vs L6 = 5 recovery legs, seq1/2/3. Censoring-safe (all legs' data required up-front; the SAME
// loss set is used for both depths so the comparison is paired). Wipe = all legs lose. Breakeven irrelevant here —
// we compare wipe rates across rules at fixed depth, and depths against each other.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49,56,63,70,77').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||6);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const stepDir=(seq,r,orig)=>{const opp=orig==='HIGHER'?'LOWER':'HIGHER'; return seq===1?orig : seq===3?opp : (r%2===0?opp:orig);};
function ladder(fromMap, cl, fromT, origDir, seq, legs){
  for(let r=0;r<legs;r++){ const Te=fromT+120*(r+1); if(!fromMap.has(Te)||!fromMap.has(Te+60)) return null; }   // censoring-safe
  for(let r=0;r<legs;r++){ const ei=fromMap.get(fromT+120*(r+1)), si=fromMap.get(fromT+120*(r+1)+60);
    if(cl[si]===cl[ei]) continue;
    if((stepDir(seq,r,origDir)==='HIGHER')===(cl[si]>cl[ei])) return {wiped:false}; }
  return {wiped:true};
}
const mk=()=>{const o={};for(const L of [3,4,5])for(const s of [1,2,3])o['L'+(L+1)+'s'+s]={w:0,n:0};return o;};
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='x'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const acc={IS:mk(),OOS:mk()}; let totalLosses=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      const fromMap=new Map(arr.map((c,ix)=>[c.from,ix]));
      for(let i=60;i<arr.length-14;i++){ if(m9[i]==null||m60[i]==null)continue; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)continue; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))continue;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))continue; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))continue;
        if(cl[i+1]===cl[i])continue; if((dir==='HIGHER')===(cl[i+1]>cl[i]))continue;   // losses only
        // paired: require BOTH depths resolvable for all seqs (legs=5 superset covers legs=4)
        const fromT=arr[i].from;
        const r5=ladder(fromMap,cl,fromT,dir,2,5); if(r5==null) continue;   // data check via legs=5
        totalLosses++;
        for(const s of [1,2,3]){ const r3=ladder(fromMap,cl,fromT,dir,s,3), r4=ladder(fromMap,cl,fromT,dir,s,4), r5s=ladder(fromMap,cl,fromT,dir,s,5);
          if(r3){const a=A['L4s'+s]; a.n++; if(r3.wiped)a.w++;} if(r4){const a=A['L5s'+s]; a.n++; if(r4.wiped)a.w++;}
          if(r5s){const a=A['L6s'+s]; a.n++; if(r5s.wiped)a.w++;} }
      }
    }
  }
  const fmt=(x)=>`${x.n?(x.w/x.n*100).toFixed(2):'--'}%±${ci(x.w,x.n).toFixed(2)}`;
  console.log(`\n=== L5 vs L6 ladder wipe by sequence · ${totalLosses} paired 10x20 losses · same-asset immediate recovery ===`);
  for(const [lab,A] of [['IS (first '+ISWINS+' windows)',acc.IS],['OOS (rest)',acc.OOS]]){
    console.log(`\n${lab}  (n=${A.L5s2.n})`);
    console.log(`  seq  | L4 wipe (3 legs)   | L5 wipe (4 legs)   | L6 wipe (5 legs)`);
    for(const s of [1,2,3]) console.log(`  seq${s} | ${fmt(A['L4s'+s]).padEnd(18)} | ${fmt(A['L5s'+s]).padEnd(18)} | ${fmt(A['L6s'+s])}`);
  }
  console.log(`\nCheck: (1) does seq2 stay lowest at L6 in both halves? (2) is L6 wipe ≈ half of L5 (one more ~50% leg)?`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
