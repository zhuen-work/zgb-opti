// FCB strategy backtest (user 2026-06-29): Fractal Chaos Bands (2-2 Bill Williams fractals).
// LOWER = RED breakout candle closes below lower band, then 1 GREEN fade candle STILL below band → enter LOWER. HIGHER mirrors.
// Bands use only CONFIRMED fractals (centre ≤ t-2). Temporal IS/OOS. PASS = OOS>=BE+1pp & OOS n>=150 & IS>=BE.
// Reports the literal spec + 2 sensitivity variants (any-colour breakout; fresh-cross-only).
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const LOOK = Number(process.env.FCB_LOOKBACK||120);
const BLOCKS=Number(process.env.BLOCKS||18); const BE=53.2, MARGIN=1.0, MINSAMP=150;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__fb){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__fbsock=this;}catch(e){}return O.call(this,d);};window.__fb=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__fbsock&&window.__fbsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__fbsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,50)); }}
  await new Promise(r=>setTimeout(r,10000));
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  // latest confirmed up/down fractal band as of t (centre j needs j+2<=t -> k>=2)
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60;
      if(up==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
        if(a&&a1&&a2&&p1&&p2 && a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi) up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120);
        if(a&&a1&&a2&&p1&&p2 && a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo) lo=a.lo;}
    } return {up,lo}; };
  const V={lit:{is:[],oos:[]}, anycol:{is:[],oos:[]}, fresh:{is:[],oos:[]}};
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+60),A=M.get(t-60); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      // LOWER setups
      if(lo!=null && A.c<lo && B.c<lo){           // both breakout + fade still below band
        const win=(nxt.c<B.c); const oos=(t>=split);
        const fadeGreen=B.c>B.o, breakRed=A.c<A.o;
        const beforeIn = (()=>{const Z=M.get(t-120); return Z? Z.c>=lo : false;})();  // candle before breakout was inside band (fresh cross)
        if(breakRed && fadeGreen) V.lit[oos?'oos':'is'].push(win);
        if(fadeGreen)             V.anycol[oos?'oos':'is'].push(win);
        if(breakRed && fadeGreen && beforeIn) V.fresh[oos?'oos':'is'].push(win);
      }
      // HIGHER setups (mirror)
      if(up!=null && A.c>up && B.c>up){
        const win=(nxt.c>B.c); const oos=(t>=split);
        const fadeRed=B.c<B.o, breakGreen=A.c>A.o;
        const beforeIn = (()=>{const Z=M.get(t-120); return Z? Z.c<=up : false;})();
        if(breakGreen && fadeRed) V.lit[oos?'oos':'is'].push(win);
        if(fadeRed)               V.anycol[oos?'oos':'is'].push(win);
        if(breakGreen && fadeRed && beforeIn) V.fresh[oos?'oos':'is'].push(win);
      }
    }
  }
  const wr=a=>{const w=a.filter(Boolean).length,n=a.length; return {s:n?`${(100*w/n).toFixed(1)}% (${String(w).padStart(3)}/${String(n).padStart(3)})`:'  -  ',wr:n?100*w/n:0,n};};
  const show=(label,v)=>{const is=wr(v.is),oo=wr(v.oos); const all=wr([...v.is,...v.oos]); const pass=oo.n>=MINSAMP&&oo.wr>=BE+MARGIN&&is.wr>=BE;
    console.log(`  ${label.padEnd(26)} ${all.s.padEnd(17)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${is.s.padEnd(16)} OOS ${oo.s.padEnd(16)} ${pass?'✅':'❌'}`);};
  console.log(`\n=== FCB STRATEGY · Fractal Chaos Bands (2-2 confirmed) · ${days.toFixed(1)}d · BE ~${BE}% · temporal IS(oldest60)/OOS(newest40) ===\n`);
  console.log(`  variant                    all WR            /day   in-sample          out-of-sample      verdict`);
  show('literal (spec: red→1grn)', V.lit);
  show('any-colour breakout', V.anycol);
  show('fresh-cross only', V.fresh);
  console.log('\n  literal = the exact spec. Pass = OOS>=BE+1pp & OOS n>=150 & IS>=BE.');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
