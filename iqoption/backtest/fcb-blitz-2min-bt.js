// Blitz-2min horizon test (user 2026-07-03): same FCB signal + CMO(9) gate as live, but settle the trade
// 2 MINUTES after entry (Blitz fixed-duration) instead of 1-min candle-close (digital). Question: does the
// FCB edge survive / change at a 2-min-forward horizon? Reports 1-min vs 2-min side by side, IS/OOS.
//
// Timing model: fade candle B closes at t+TF (=entry moment, bot fires at candle boundary). Entry spot ≈ B.c ≈ open(nxt).
//   1-min digital settles at close of nxt  = candle from=t+TF  -> nxt.c
//   2-min Blitz   settles 120s after entry = close of candle from=t+2*TF -> nx2.c
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120);
const N=9;                                   // CMO period (live default)
const OB=Number(process.env.FCB_CMO_OB||50); // live gate band
const CMO_ON = process.env.NO_CMO!=='1';     // apply the live CMO gate (default on)
const BLOCKS=Number(process.env.BLOCKS||24);
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===TF){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__cm){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__cmsock=this;}catch(e){}return O.call(this,d);};window.__cm=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__cmsock&&window.__cmsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__cmsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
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
  const cmoAt=(M,t)=>{ let su=0,sd=0; for(let k=0;k<N;k++){ const c1=M.get(t-k*TF), c0=M.get(t-(k+1)*TF); if(!c1||!c0)return null; const d=c1.c-c0.c; if(d>0)su+=d; else sd+=-d; }
    const den=su+sd; return den===0?0:100*(su-sd)/den; };
  const mk=()=>({is:[],oos:[]});
  const V={ h1:mk(), h2:mk() };   // h1 = 1-min outcome, h2 = 2-min outcome, same signal set
  let dropped2=0;
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+TF),A=M.get(t-TF),nx2=M.get(t+2*TF); if(!B||!nxt||!A)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      if(CMO_ON){ const cmo=cmoAt(M,t); if(cmo==null)continue; const H=dir==='HIGHER'; const ok = H?(cmo<=OB):(cmo>=-OB); if(!ok)continue; }
      const bk=t>=split?'oos':'is';
      if(nxt.c!==B.c){ const win1 = dir==='LOWER'?(nxt.c<B.c):(nxt.c>B.c); V.h1[bk].push(win1); }
      if(nx2){ if(nx2.c!==B.c){ const win2 = dir==='LOWER'?(nx2.c<B.c):(nx2.c>B.c); V.h2[bk].push(win2); } } else dropped2++;
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length;return{wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const bes=[{p:0.93,be:100/1.93},{p:0.90,be:100/1.90},{p:0.88,be:100/1.88}];
  const mark=(o)=>{ if(!o.n)return ''; return bes.map(x=>`${(x.p*100)|0}%:${o.wr>=x.be?'✅':'❌'}`).join(' '); };
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);console.log(`  ${label.padEnd(16)} ${fmt(all).padEnd(19)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)}  ${mark(all)}`);};
  console.log(`\n===== FCB${CMO_ON?` + CMO(${N}) gate ±${OB}`:' (no gate)'} · 1-min vs Blitz-2min horizon · ${days.toFixed(1)}d · ${total} bars · IS/OOS =====\n`);
  console.log(`  horizon          all WR              /day   in-sample           out-of-sample       BE@payout (52.6/52.6/53.2)`);
  row('1-min (digital)', V.h1);
  row('2-min (Blitz)', V.h2);
  console.log(`\n  Same signal set; only the settle reference differs (nxt.c vs +2 candle close). BE: 93%→51.8%  90%→52.6%  88%→53.2%. dropped2=${dropped2}\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
