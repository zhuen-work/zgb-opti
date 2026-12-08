// FCB EDGE RESEARCH (user 2026-06-30). One candle-fetch, many filters tested on the FCB literal signal set.
// For each bucket: IS (oldest 60%) / OOS (newest 40%) continuation WR. A bucket is a CANDIDATE if EITHER direction clears
// BE+1pp robustly (n>=150 OOS): bet CONTINUATION if WR>=BE+1, or bet REVERSAL if WR<=100-BE-1 (since reversal = 1-cont).
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const LOOK = Number(process.env.FCB_LOOKBACK||120);
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2, MARGIN=1.0, MINSAMP=150;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__fr){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__frsock=this;}catch(e){}return O.call(this,d);};window.__fr=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__frsock&&window.__frsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__frsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,40)); }}
  await new Promise(r=>setTimeout(r,12000));
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60;
      if(up==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
        if(a&&a1&&a2&&p1&&p2 && a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi) up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
        if(a&&a1&&a2&&p1&&p2 && a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo) lo=a.lo;}
    } return {up,lo}; };
  const smaC=(M,t,n)=>{let s=0;for(let k=0;k<n;k++){const x=M.get(t-k*60);if(!x)return null;s+=x.c;}return s/n;};
  const atr=(M,t,n)=>{let s=0,c=0;for(let k=0;k<n;k++){const x=M.get(t-k*60);if(!x)return null;s+=(x.hi-x.lo);c++;}return c?s/c:null;};
  const S=[];  // signal records
  for(const id of IDS){ const M=got[id]; if(!M)continue; const name=ASSETS[id];
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+60),A=M.get(t-60); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null, band=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo){dir='LOWER';band=lo;}
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up){dir='HIGHER';band=up;}
      if(!dir)continue;
      const win = dir==='LOWER' ? (nxt.c<B.c) : (nxt.c>B.c);
      const oos = t>=split;
      const hr = new Date(t*1000).getUTCHours();
      const distAbs = dir==='LOWER' ? (band-B.c) : (B.c-band);
      const distPct = distAbs/B.c;
      const a14 = atr(M,t,14); const distATR = a14&&a14>0 ? distAbs/a14 : null;
      const sma60 = smaC(M,t,60), sma20=smaC(M,t,20), sma20p=smaC(M,t-3*60,20);
      const withTrend60 = sma60!=null ? (dir==='LOWER'? B.c<sma60 : B.c>sma60) : null;
      const slopeAlign = (sma20!=null&&sma20p!=null) ? (dir==='LOWER'? sma20<sma20p : sma20>sma20p) : null;
      const bw = (up!=null&&lo!=null) ? (up-lo)/B.c : null;
      // run of consecutive candles beyond the band (closes), ending at A
      let runB=0; for(let k=1;k<=20;k++){const x=M.get(t-k*60); if(!x)break; const beyond = dir==='LOWER'? x.c<band : x.c>band; if(beyond)runB++; else break;}
      S.push({name,dir,win,oos,hr,distPct,distATR,withTrend60,slopeAlign,bw,runB});
    }
  }
  // reporting
  const wr=a=>{const w=a.filter(s=>s.win).length,n=a.length; return {wr:n?100*w/n:0,n,w};};
  const fmtWR=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  // candidate test: either continuation>=BE+1 robustly, or reversal (=100-cont)>=BE+1 robustly
  const verdict=(is,oo)=>{
    if(oo.n<MINSAMP) return '· (n<'+MINSAMP+')';
    if(oo.wr>=BE+MARGIN && is.wr>=BE) return '✅ CONT +'+(oo.wr-BE).toFixed(1);
    const cor=100-oo.wr, cir=100-is.wr;  // reversal WR
    if(cor>=BE+MARGIN && cir>=BE) return '✅ REV  +'+(cor-BE).toFixed(1);
    const best=Math.max(oo.wr,100-oo.wr);
    return '❌ best '+best.toFixed(1);
  };
  const tbl=(title,keyFn,order)=>{
    console.log(`\n--- ${title} ---`);
    console.log(`  bucket            /d    IS                  OOS                 verdict`);
    const groups={}; for(const s of S){const k=keyFn(s); if(k==null)continue; (groups[k]=groups[k]||[]).push(s);}
    let keys=Object.keys(groups); if(order) keys.sort(order); else keys.sort();
    for(const k of keys){const g=groups[k]; const is=wr(g.filter(s=>!s.oos)),oo=wr(g.filter(s=>s.oos)),all=wr(g);
      console.log(`  ${String(k).padEnd(16)} ${(g.length/days).toFixed(0).padStart(4)}  ${fmtWR(is).padEnd(19)} ${fmtWR(oo).padEnd(19)} ${verdict(is,oo)}`);}
  };
  const all=wr(S);
  console.log(`\n================ FCB EDGE RESEARCH · ${days.toFixed(1)}d · ${S.length} signals · overall CONT ${all.wr.toFixed(1)}% / REV ${(100-all.wr).toFixed(1)}% · BE ${BE}% ================`);
  console.log(`(✅ = that bet clears BE+${MARGIN}pp in BOTH IS & OOS with OOS n>=${MINSAMP}. CONT=bet continuation, REV=bet the fade/reversal.)`);
  tbl('DIRECTION', s=>s.dir);
  tbl('PER-ASSET', s=>s.name);
  tbl('TIME-OF-DAY (UTC hour)', s=>String(s.hr).padStart(2,'0'), (a,b)=>Number(a)-Number(b));
  tbl('DISTANCE BEYOND BAND (×ATR14)', s=> s.distATR==null?null : s.distATR<=0.25?'1 ≤0.25':s.distATR<=0.5?'2 0.25-0.5':s.distATR<=1?'3 0.5-1':s.distATR<=2?'4 1-2':'5 >2', (a,b)=>a.localeCompare(b));
  tbl('TREND ALIGN vs SMA60', s=> s.withTrend60==null?null : (s.withTrend60?'with-trend':'counter'));
  tbl('SMA20 SLOPE ALIGN', s=> s.slopeAlign==null?null : (s.slopeAlign?'aligned':'against'));
  tbl('RUN BEYOND BAND (candles)', s=> s.runB==null?null : s.runB<=1?'1':s.runB<=2?'2':s.runB<=3?'3':s.runB<=5?'4-5':'6+', (a,b)=>a.localeCompare(b));
  tbl('BAND WIDTH (%price)', s=> s.bw==null?null : s.bw<0.001?'1 <0.1%':s.bw<0.003?'2 0.1-0.3%':s.bw<0.006?'3 0.3-0.6%':s.bw<0.01?'4 0.6-1%':'5 >1%', (a,b)=>a.localeCompare(b));
  console.log('\n================ END ================\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
