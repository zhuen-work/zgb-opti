// FCB win/loss BODY-SIZE comparison (user 2026-06-30). For each FCB literal signal (red breakout below lower band → 1 green
// fade still below → LOWER; mirror higher), record the FADE candle (B, the signal) and BREAKOUT candle (A) body — normalized
// two ways: BR = body/range (0..1), MULT = body / mean(prior 2 bodies). Split by WIN/LOSS. Also WR bucketed by fade-body MULT.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const LOOK = Number(process.env.FCB_LOOKBACK||120);
const BLOCKS=Number(process.env.BLOCKS||18); const BE=53.2;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__fbd){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__fbdsock=this;}catch(e){}return O.call(this,d);};window.__fbd=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__fbdsock&&window.__fbdsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__fbdsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,50)); }}
  await new Promise(r=>setTimeout(r,10000));
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const days=((tMax-tMin)/86400)||1;
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60;
      if(up==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
        if(a&&a1&&a2&&p1&&p2 && a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi) up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
        if(a&&a1&&a2&&p1&&p2 && a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo) lo=a.lo;}
    } return {up,lo}; };
  const bodyOf=c=>Math.abs(c.c-c.o);
  const brOf=c=>{const r=c.hi-c.lo; return r>0?Math.abs(c.c-c.o)/r:null;};
  const multAt=(M,t)=>{const x=M.get(t),p1=M.get(t-60),p2=M.get(t-120); if(!x||!p1||!p2)return null; const m=(bodyOf(p1)+bodyOf(p2))/2; return m>0?bodyOf(x)/m:(bodyOf(x)>0?99:null);};
  const sigs=[];  // {win, fadeBR, breakBR, fadeMult, breakMult}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+60),A=M.get(t-60); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const win = dir==='LOWER' ? (nxt.c<B.c) : (nxt.c>B.c);
      sigs.push({win, fadeBR:brOf(B), breakBR:brOf(A), fadeMult:multAt(M,t), breakMult:multAt(M,t-60)});
    }
  }
  const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:NaN;
  const median=a=>{if(!a.length)return NaN; const s=[...a].sort((x,y)=>x-y); const m=s.length>>1; return s.length%2?s[m]:(s[m-1]+s[m])/2;};
  const col=(arr,key)=>arr.map(s=>s[key]).filter(v=>v!=null&&!isNaN(v));
  const W=sigs.filter(s=>s.win), L=sigs.filter(s=>!s.win);
  const fmt=n=>isNaN(n)?'  -  ':n.toFixed(3);
  console.log(`\n=== FCB win/loss BODY comparison · ${days.toFixed(1)}d · ${sigs.length} signals (${W.length}W / ${L.length}L = ${(100*W.length/sigs.length).toFixed(1)}% WR) · BE ~${BE}% ===\n`);
  console.log(`  metric                       WINS                 LOSSES               Δ(win-loss)`);
  const rowM=(label,key)=>{const w=col(W,key),l=col(L,key); const mw=mean(w),ml=mean(l),dw=median(w),dl=median(l);
    console.log(`  ${label.padEnd(26)} mean ${fmt(mw)} med ${fmt(dw)}   mean ${fmt(ml)} med ${fmt(dl)}   ${(mw-ml>=0?'+':'')}${fmt(mw-ml)}`);};
  rowM('fade body/range (BR)','fadeBR');
  rowM('fade body ×mean(prior2)','fadeMult');
  rowM('breakout body/range (BR)','breakBR');
  rowM('breakout body ×mean(prior2)','breakMult');
  // WR bucketed by fade-body MULT — would a body filter help?
  const buckets=[[0,0.5],[0.5,1],[1,1.5],[1.5,2],[2,3],[3,99]];
  console.log(`\n  --- WR by FADE-body multiple (×mean prior 2 bodies) ---`);
  console.log(`  bucket        n     WR        vs BE`);
  for(const [lo,hi] of buckets){ const a=sigs.filter(s=>s.fadeMult!=null&&s.fadeMult>lo&&s.fadeMult<=hi); const n=a.length, w=a.filter(s=>s.win).length; const wr=n?100*w/n:0;
    console.log(`  ${(lo+'-'+(hi===99?'∞':hi)).padEnd(12)} ${String(n).padStart(5)}  ${n?wr.toFixed(1)+'%':'  -  '}    ${n?(wr>=BE?'✅ +'+(wr-BE).toFixed(1):'❌ '+(wr-BE).toFixed(1)):''}`);}
  console.log(`\n  --- WR by BREAKOUT-body multiple ---`);
  console.log(`  bucket        n     WR        vs BE`);
  for(const [lo,hi] of buckets){ const a=sigs.filter(s=>s.breakMult!=null&&s.breakMult>lo&&s.breakMult<=hi); const n=a.length, w=a.filter(s=>s.win).length; const wr=n?100*w/n:0;
    console.log(`  ${(lo+'-'+(hi===99?'∞':hi)).padEnd(12)} ${String(n).padStart(5)}  ${n?wr.toFixed(1)+'%':'  -  '}    ${n?(wr>=BE?'✅ +'+(wr-BE).toFixed(1):'❌ '+(wr-BE).toFixed(1)):''}`);}
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
