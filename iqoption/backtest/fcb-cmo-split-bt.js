// Does the CMO(9) VALUE at the fade candle separate FCB wins from losses? (user 2026-07-01)
// For every raw FCB signal: compute CMO(9) at fade candle, record win/loss + CMO. Report mean/median CMO (wins vs losses),
// |CMO| magnitude, split by direction, and WR bucketed by CMO band. IS/OOS. BE ~53.2%.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120), N=9;
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===TF){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__cx){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__cxsock=this;}catch(e){}return O.call(this,d);};window.__cx=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__cxsock&&window.__cxsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__cxsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:TF,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,40)); }}
  await new Promise(r=>setTimeout(r,13000));
  let tMin=Infinity,tMax=-Infinity,total=0; for(const id of IDS){const M=got[id];if(!M)continue;total+=M.size;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*TF;
      if(up==null){const a=M.get(j),a1=M.get(j-TF),a2=M.get(j-2*TF),p1=M.get(j+TF),p2=M.get(j+2*TF); if(a&&a1&&a2&&p1&&p2&&a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi)up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-TF),a2=M.get(j-2*TF),p1=M.get(j+TF),p2=M.get(j+2*TF); if(a&&a1&&a2&&p1&&p2&&a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo)lo=a.lo;}
    } return {up,lo}; };
  const cmoAt=(M,t)=>{ let su=0,sd=0; for(let k=0;k<N;k++){ const c1=M.get(t-k*TF), c0=M.get(t-(k+1)*TF); if(!c1||!c0)return null; const d=c1.c-c0.c; if(d>0)su+=d; else sd+=-d; } const den=su+sd; return den===0?0:100*(su-sd)/den; };
  const S=[];  // {win, cmo, signed(cmo in trade-dir), dir, oos}
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+TF),A=M.get(t-TF); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const cmo=cmoAt(M,t); if(cmo==null)continue;
      const win = dir==='LOWER'?(nxt.c<B.c):(nxt.c>B.c);
      // signed = CMO oriented in the trade direction (HIGHER: +cmo is with-trade; LOWER: flip so + = with-trade/more-down-momentum)
      const signed = dir==='HIGHER'? cmo : -cmo;
      S.push({win, cmo, signed, dir, oos:t>=split});
    }
  }
  const mean=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:NaN;
  const median=a=>{if(!a.length)return NaN;const s=[...a].sort((x,y)=>x-y);const m=s.length>>1;return s.length%2?s[m]:(s[m-1]+s[m])/2;};
  const sd=a=>{if(a.length<2)return NaN;const m=mean(a);return Math.sqrt(a.reduce((s,x)=>s+(x-m)*(x-m),0)/(a.length-1));};
  const col=(arr,k)=>arr.map(s=>s[k]).filter(v=>v!=null&&!isNaN(v));
  const W=S.filter(s=>s.win), L=S.filter(s=>!s.win);
  const f=n=>isNaN(n)?'  -  ':(n>=0?'+':'')+n.toFixed(2);
  console.log(`\n===== FCB fade-candle CMO(9): WIN vs LOSS · ${days.toFixed(1)}d · ${S.length} sigs (${W.length}W/${L.length}L=${(100*W.length/S.length).toFixed(1)}%) · BE ${BE}% =====\n`);
  const rowM=(label,kw,kl,arrW,arrL)=>{const w=col(arrW,kw),l=col(arrL,kl);console.log(`  ${label.padEnd(30)} WIN mean ${f(mean(w))} med ${f(median(w))} sd ${f(sd(w))}   LOSS mean ${f(mean(l))} med ${f(median(l))} sd ${f(sd(l))}   Δmean ${f(mean(w)-mean(l))}`);};
  rowM('CMO (raw value)','cmo','cmo',W,L);
  rowM('CMO signed (+ = with-trade)','signed','signed',W,L);
  rowM('|CMO| (magnitude/extension)',null,null,W.map(s=>({m:Math.abs(s.cmo)})),L.map(s=>({m:Math.abs(s.cmo)})));
  // fix magnitude row (uses key 'm')
  { const w=W.map(s=>Math.abs(s.cmo)), l=L.map(s=>Math.abs(s.cmo)); }
  const HW=W.filter(s=>s.dir==='HIGHER'),HL=L.filter(s=>s.dir==='HIGHER'),LW=W.filter(s=>s.dir==='LOWER'),LL=L.filter(s=>s.dir==='LOWER');
  rowM('  HIGHER: CMO','cmo','cmo',HW,HL);
  rowM('  LOWER: CMO','cmo','cmo',LW,LL);
  const wrOf=a=>{const n=a.length,w=a.filter(s=>s.win).length;return{n,wr:n?100*w/n:0};};
  const fwr=o=>o.n?`${o.wr.toFixed(1)}%(${o.n})`:'  -  ';
  console.log(`\n  --- WR by CMO band (raw value at fade) · IS/OOS ---`);
  console.log(`  band            all         IS           OOS          verdict`);
  const edges=[-100,-75,-50,-25,0,25,50,75,100.01];
  for(let i=0;i<edges.length-1;i++){const a=S.filter(s=>s.cmo>edges[i]&&s.cmo<=edges[i+1]);
    const all=wrOf(a),is=wrOf(a.filter(s=>!s.oos)),oo=wrOf(a.filter(s=>s.oos));
    const pass=oo.n>=150&&oo.wr>=BE+1&&is.wr>=BE, passRev=oo.n>=150&&(100-oo.wr)>=BE+1&&(100-is.wr)>=BE;
    console.log(`  ${((edges[i])+'..'+(edges[i+1]>100?100:edges[i+1])).padEnd(14)} ${fwr(all).padEnd(11)} ${fwr(is).padEnd(12)} ${fwr(oo).padEnd(12)} ${pass?'✅':passRev?'✅REV':(is.wr>=50&&oo.wr>=50?'~':'❌')}`);}
  console.log(`\n  --- WR by SIGNED CMO (+ = momentum WITH trade dir) ---`);
  console.log(`  band            all         IS           OOS          verdict`);
  for(let i=0;i<edges.length-1;i++){const a=S.filter(s=>s.signed>edges[i]&&s.signed<=edges[i+1]);
    const all=wrOf(a),is=wrOf(a.filter(s=>!s.oos)),oo=wrOf(a.filter(s=>s.oos));
    const pass=oo.n>=150&&oo.wr>=BE+1&&is.wr>=BE, passRev=oo.n>=150&&(100-oo.wr)>=BE+1&&(100-is.wr)>=BE;
    console.log(`  ${((edges[i])+'..'+(edges[i+1]>100?100:edges[i+1])).padEnd(14)} ${fwr(all).padEnd(11)} ${fwr(is).padEnd(12)} ${fwr(oo).padEnd(12)} ${pass?'✅':passRev?'✅REV':(is.wr>=50&&oo.wr>=50?'~':'❌')}`);}
  console.log(`\n  Δmean near 0 + flat WR across bands = CMO value carries no win/loss signal. ✅ = clears BE+1 both halves (n>=150).\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
