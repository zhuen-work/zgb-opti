// FCB + CMO-conditional fade count (user 2026-07-02): if CMO(9) at the 1st fade candle is in the OB/OS zone (extended),
// require a 2ND fade candle (also beyond band) before entry; if not in zone, enter after 1 fade (standard FCB).
// Compares: raw 1-fade, not-in-zone 1-fade (= current gate), in-zone 1-fade (what it WOULD do), in-zone 2-fade (new), combined. IS/OOS.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120), N=9, OB=Number(process.env.FCB_CMO_OB||50);
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===TF){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__c2){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__c2sock=this;}catch(e){}return O.call(this,d);};window.__c2=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__c2sock&&window.__c2sock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__c2sock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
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
  const mk=()=>({is:[],oos:[]});
  const V={raw1:mk(), nz1:mk(), iz1:mk(), iz2:mk(), comb:mk()};
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      // 1st-fade setup detected at candle B=t (breakout A=t-1)
      const A=M.get(t-TF), B=M.get(t), nxt1=M.get(t+TF); if(!A||!B||!nxt1) continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null) continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';        // red break below + green fade still below
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';   // green break above + red fade still above
      if(!dir) continue;
      const cmo=cmoAt(M,t); if(cmo==null) continue;
      const bk=t>=split?'oos':'is';
      const win1 = nxt1.c===B.c ? null : (dir==='LOWER'? nxt1.c<B.c : nxt1.c>B.c);   // 1-fade outcome (enter t+1 vs B.close)
      const inZone = dir==='HIGHER' ? (cmo>OB) : (cmo<-OB);
      if(win1!=null){ V.raw1[bk].push(win1); (inZone?V.iz1:V.nz1)[bk].push(win1); }
      if(!inZone){ if(win1!=null) V.comb[bk].push(win1); }          // not-in-zone → 1 fade (part of combined)
      else {
        // in-zone → require 2nd fade C=t+TF (counter-colour & still beyond band), enter t+2
        const C=M.get(t+TF), nxt2=M.get(t+2*TF); if(!C||!nxt2) continue;
        const c2ok = dir==='LOWER' ? (C.c>C.o && C.c<lo) : (C.c<C.o && C.c>up);
        if(!c2ok) continue;                                          // 2nd fade invalid → no trade
        if(nxt2.c===C.c) continue;
        const win2 = dir==='LOWER'? nxt2.c<C.c : nxt2.c>C.c;
        V.iz2[bk].push(win2); V.comb[bk].push(win2);                 // in-zone → 2 fades (part of combined)
      }
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length;return{wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(is,oo)=>{if(oo.n<80)return `· (n=${oo.n})`; return (oo.wr>=BE+1&&is.wr>=BE)?'✅':(is.wr>=50&&oo.wr>=50?'~ >50 <BE':'❌');};
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);console.log(`  ${label.padEnd(30)} ${fmt(all).padEnd(18)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(17)} OOS ${fmt(oo).padEnd(17)} ${verdict(is,oo)}`);};
  console.log(`\n===== FCB + CMO-conditional fade count (OB/OS ±${OB}) · ${days.toFixed(1)}d · ${total} bars · BE ~${BE}% · IS/OOS =====\n`);
  console.log(`  variant                        all WR             /day   in-sample          out-of-sample      verdict`);
  row('raw FCB 1-fade (baseline)', V.raw1);
  row('not-in-zone 1-fade (=current)', V.nz1);
  row('in-zone 1-fade (what it WAS)', V.iz1);
  row('in-zone 2-fade (NEW)', V.iz2);
  row('COMBINED (nz 1-fade + iz 2-fade)', V.comb);
  console.log(`\n  Key question: does "in-zone 2-fade" beat "in-zone 1-fade"? If ~same ~50%, the extra fade doesn't help (just delays).`);
  console.log(`  ✅ = OOS>=BE+1 & IS>=BE (n>=80).\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
