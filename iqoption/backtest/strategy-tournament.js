// STRATEGY TOURNAMENT: pit the current 10x20 against a panel of other entry rules (indicators/patterns/gates) on the
// SAME candles. Each rule emits HIGHER/LOWER/null at candle i; settle next candle. Report raw WR ± CI, IS/OOS, sample N.
// Sort by OOS WR. FLAG any strategy whose lower-CI > breakeven (53.19% @ 0.88 payout) in BOTH halves = beats the house.
// Goal: find anything that beats 10x20 (≈48.8%) — ideally clears breakeven.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||3);
const PAYOUT=Number(process.env.PAYOUT||0.88); const BE=1/(1+PAYOUT)*100; const HOUR=process.env.HOUR?Number(process.env.HOUR):null;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
function rsiArr(cl,n=14){const o=new Array(cl.length).fill(null);let g=0,l=0;for(let i=1;i<cl.length;i++){const d=cl[i]-cl[i-1],u=d>0?d:0,dn=d<0?-d:0;if(i<=n){g+=u;l+=dn;if(i===n){g/=n;l/=n;o[i]=100-100/(1+(l===0?100:g/l));}}else{g=(g*(n-1)+u)/n;l=(l*(n-1)+dn)/n;o[i]=100-100/(1+(l===0?100:g/l));}}return o;}
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;}return {U,L,m};}
function stochArr(cl,hi,lo,n=14){const o=new Array(cl.length).fill(null);for(let i=n-1;i<cl.length;i++){let hh=-1e18,ll=1e18;for(let j=i-n+1;j<=i;j++){if(hi[j]>hh)hh=hi[j];if(lo[j]<ll)ll=lo[j];}o[i]=hh===ll?50:(cl[i]-ll)/(hh-ll)*100;}return o;}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
// ---- strategy panel: fn(i, C) -> 'HIGHER'|'LOWER'|null  (C = computed arrays) ----
const HI='HIGHER',LO='LOWER';
const STRAT = {
  '10x20 (current)': (i,C)=>{ const {cl,m9,m10,m20,m60,hist,sar,col,hi,lo}=C; if(m9[i]==null||m60[i]==null)return null; const c=cl[i],h=hi[i],l=lo[i];
    const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
    let dir=null; if(sd){if(c<m10[i]&&h>=m10[i])dir=LO; else if(c<m9[i]&&h>=m9[i])dir=LO;} else if(su){if(c>m10[i]&&l<=m10[i])dir=HI; else if(c>m9[i]&&l<=m9[i])dir=HI;}
    if(!dir)return null; const s=col[i],pv=col[i-1],pp=col[i-2]; const sok=dir===HI?s==='R':s==='G',pok=dir===HI?pv==='G':pv==='R',ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))return null;
    if(sar[i-1]!=null&&!(dir===HI?c>sar[i-1]:c<sar[i-1]))return null; if(hist[i]!=null&&!(dir===HI?hist[i]>0:hist[i]<0))return null; return dir; },
  'RSI<30/>70 revert': (i,C)=>{const r=C.rsi[i]; if(r==null)return null; return r<30?HI:r>70?LO:null;},
  'RSI<20/>80 revert': (i,C)=>{const r=C.rsi[i]; if(r==null)return null; return r<20?HI:r>80?LO:null;},
  'RSI cross 50 trend': (i,C)=>{const r=C.rsi[i],p=C.rsi[i-1]; if(r==null||p==null)return null; return (p<50&&r>=50)?HI:(p>50&&r<=50)?LO:null;},
  'Bollinger revert': (i,C)=>{if(C.bbU[i]==null)return null; return C.cl[i]<C.bbL[i]?HI:C.cl[i]>C.bbU[i]?LO:null;},
  'Bollinger breakout': (i,C)=>{if(C.bbU[i]==null)return null; return C.cl[i]>C.bbU[i]?HI:C.cl[i]<C.bbL[i]?LO:null;},
  'MACD hist cross': (i,C)=>{const h=C.hist[i],p=C.hist[i-1]; if(h==null||p==null)return null; return (p<=0&&h>0)?HI:(p>=0&&h<0)?LO:null;},
  'EMA9x21 cross': (i,C)=>{const a=C.e9[i],b=C.e21[i],pa=C.e9[i-1],pb=C.e21[i-1]; return (pa<=pb&&a>b)?HI:(pa>=pb&&a<b)?LO:null;},
  'Stoch<20/>80 revert': (i,C)=>{const k=C.stoch[i]; if(k==null)return null; return k<20?HI:k>80?LO:null;},
  'follow last candle': (i,C)=>{const d=C.cl[i]-C.op[i]; return d>0?HI:d<0?LO:null;},
  'fade last candle': (i,C)=>{const d=C.cl[i]-C.op[i]; return d>0?LO:d<0?HI:null;},
  '3-consec revert': (i,C)=>{const a=C.col[i],b=C.col[i-1],c=C.col[i-2]; if(a===b&&b===c&&a!=='-')return a==='R'?HI:LO; return null;},
  '3-consec follow': (i,C)=>{const a=C.col[i],b=C.col[i-1],c=C.col[i-2]; if(a===b&&b===c&&a!=='-')return a==='R'?LO:HI; return null;},
  'PSAR flip': (i,C)=>{const s=C.sar[i],sp=C.sar[i-1],c=C.cl[i],cp=C.cl[i-1]; if(s==null||sp==null)return null; const now=c>s,prev=cp>sp; return (now&&!prev)?HI:(!now&&prev)?LO:null;},
  'MA20 stretch revert': (i,C)=>{if(C.bbU[i]==null)return null; const m=C.m20[i],sd=(C.bbU[i]-m)/2; if(!sd)return null; const z=(C.cl[i]-m)/sd; return z<-1.5?HI:z>1.5?LO:null;},
};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='t'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const acc={}; for(const k in STRAT) acc[k]={ISw:0,ISn:0,OOSw:0,OOSn:0};
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),op=arr.map(c=>c.o),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const C={cl,op,hi,lo,m9:rollingSMA(cl,9),m10:rollingSMA(cl,10),m20:rollingSMA(cl,20),m60:rollingSMA(cl,60),
        hist:macdHistArr(cl),sar:psarSar(hi,lo),col:arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-')),
        rsi:rsiArr(cl),e9:emaArr(cl,9),e21:emaArr(cl,21),stoch:stochArr(cl,hi,lo)};
      const B=bb(cl); C.bbU=B.U; C.bbL=B.L;
      for(let i=60;i<arr.length-2;i++){ if(HOUR!=null && new Date(arr[i].from*1000).getUTCHours()!==HOUR) continue;
        if(cl[i+1]===cl[i])continue; const up=cl[i+1]>cl[i];
        for(const k in STRAT){ const d=STRAT[k](i,C); if(!d)continue; const win01=((d===HI)===up)?1:0; const a=acc[k];
          if(isIS){a.ISn++;a.ISw+=win01;}else{a.OOSn++;a.OOSw+=win01;} }
      }
    }
  }
  const rows=Object.entries(acc).map(([k,a])=>({k, ISpct:a.ISn?a.ISw/a.ISn*100:0, ISn:a.ISn, ISci:ci(a.ISw,a.ISn), OOSpct:a.OOSn?a.OOSw/a.OOSn*100:0, OOSn:a.OOSn, OOSci:ci(a.OOSw,a.OOSn)}));
  rows.sort((x,y)=>y.OOSpct-x.OOSpct);
  console.log(`\n=== STRATEGY TOURNAMENT${HOUR!=null?' @ '+HOUR+'h UTC':''} · breakeven ${BE.toFixed(2)}% · sorted by OOS WR ===`);
  console.log(`strategy               | IS WR (N)            | OOS WR (N)           | beats BE both?`);
  console.log(`-----------------------|----------------------|----------------------|----------------`);
  for(const r of rows){ const clears=(r.ISpct-r.ISci>BE)&&(r.OOSpct-r.OOSci>BE);
    console.log(`${r.k.padEnd(22)} | ${(r.ISpct.toFixed(1)+'%±'+r.ISci.toFixed(1)+' ('+r.ISn+')').padEnd(20)} | ${(r.OOSpct.toFixed(1)+'%±'+r.OOSci.toFixed(1)+' ('+r.OOSn+')').padEnd(20)} | ${clears?'★ YES':(r.OOSpct>BE?'OOS>BE only':'no')}`); }
  const winner=rows.find(r=>(r.ISpct-r.ISci>BE)&&(r.OOSpct-r.OOSci>BE));
  const baseOOS=rows.find(r=>r.k.startsWith('10x20')).OOSpct;
  const beatBase=rows.filter(r=>!r.k.startsWith('10x20') && r.OOSpct>baseOOS && r.ISpct>48).map(r=>r.k);
  console.log(`\n10x20 OOS = ${baseOOS.toFixed(1)}%. ${winner?'★ '+winner.k+' clears breakeven both halves.':'No strategy clears breakeven in both halves.'}`);
  console.log(beatBase.length?`Strategies beating 10x20's OOS (and >48% IS): ${beatBase.join(', ')}`:`None reliably beat 10x20.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
