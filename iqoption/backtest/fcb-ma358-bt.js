// FCB + SINGLE-MA filter (user 2026-06-30): test ONE MA at a time — period 3 vs 5 vs 8 — as the trend gate on the fade candle.
// Two readings per period: SIDE (fade close on the trend side of the MA: LOWER→close<MA, HIGHER→close>MA) and
// SLOPE (MA falling for LOWER / rising for HIGHER, vs 3 bars ago). Temporal IS/OOS. PASS = a bet clears BE+1pp BOTH halves, OOS n>=150.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const LOOK = Number(process.env.FCB_LOOKBACK||120);
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2, MARGIN=1.0, MINSAMP=150;
const PERIODS=[3,5,8];
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__fm){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__fmsock=this;}catch(e){}return O.call(this,d);};window.__fm=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__fmsock&&window.__fmsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__fmsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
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
  const mk=()=>({is:[],oos:[]});
  const V={base:mk()}; for(const P of PERIODS){V['side'+P]=mk(); V['slope'+P]=mk(); V['sideP'+P]=mk();}
  for(const id of IDS){ const M=got[id]; if(!M)continue; const name=ASSETS[id]; const isPair=(name==='USD/SEK'||name==='AUD/JPY');
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+60),A=M.get(t-60); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const win = dir==='LOWER' ? (nxt.c<B.c) : (nxt.c>B.c);
      const bk = t>=split?'oos':'is';
      V.base[bk].push(win);
      for(const P of PERIODS){
        const ma=smaC(M,t,P), maP=smaC(M,t-3*60,P); if(ma==null)continue;
        const side = dir==='LOWER' ? (B.c<ma) : (B.c>ma);
        if(side){ V['side'+P][bk].push(win); if(isPair) V['sideP'+P][bk].push(win); }
        if(maP!=null){ const slope = dir==='LOWER' ? (ma<maP) : (ma>maP); if(slope) V['slope'+P][bk].push(win); }
      }
    }
  }
  const wr=a=>{const w=a.filter(Boolean).length,n=a.length; return {wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(isA,ooA)=>{ if(ooA.n<MINSAMP)return '· (n<'+MINSAMP+')';
    if(ooA.wr>=BE+MARGIN&&isA.wr>=BE) return '✅ CONT +'+(ooA.wr-BE).toFixed(1);
    if((100-ooA.wr)>=BE+MARGIN&&(100-isA.wr)>=BE) return '✅ REV +'+((100-ooA.wr)-BE).toFixed(1);
    return '❌ best '+Math.max(ooA.wr,100-ooA.wr).toFixed(1);};
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);
    console.log(`  ${label.padEnd(24)} ${fmt(all).padEnd(18)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)} ${verdict(is,oo)}`);};
  console.log(`\n================ FCB + SINGLE-MA gate · 3 vs 5 vs 8 · ${days.toFixed(1)}d · BE ${BE}% · temporal IS/OOS ================\n`);
  console.log(`  variant                  all WR             /day   in-sample           out-of-sample       verdict`);
  row('FCB baseline (all)', V.base);
  console.log(`  --- SIDE: fade close on trend side of the MA ---`);
  for(const P of PERIODS) row(`MA${P} side`, V['side'+P]);
  console.log(`  --- SLOPE: MA falling(LOWER)/rising(HIGHER) ---`);
  for(const P of PERIODS) row(`MA${P} slope`, V['slope'+P]);
  console.log(`  --- best-MA SIDE × {USD/SEK,AUD/JPY} ---`);
  for(const P of PERIODS) row(`MA${P} side × pair`, V['sideP'+P]);
  console.log('\n  ✅ = bet clears BE+1pp in BOTH IS & OOS, OOS n>=150. CONT=continuation, REV=fade/reversal.');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
