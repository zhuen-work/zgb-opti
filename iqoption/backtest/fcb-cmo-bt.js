// FCB + Chande Momentum Oscillator(9) gate (user 2026-07-01): don't chase an exhausted breakout.
//  HIGHER valid only if CMO has NOT crossed into the OVERBOUGHT zone (CMO <= +OB) ; LOWER only if NOT in OVERSOLD (CMO >= -OB).
// Tests: instantaneous (CMO at fade candle) + window (CMO didn't touch the zone in the last W candles), OB in {50,40}. IS/OOS.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120);
const N=9;                                  // CMO period
const W=Number(process.env.CMO_WIN||3);     // window candles for the "did not cross" variant
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2;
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
  // CMO(N) at candle t from N close-to-close changes ending at t. Returns null on gap/insufficient history.
  const cmoAt=(M,t)=>{ let su=0,sd=0; for(let k=0;k<N;k++){ const c1=M.get(t-k*TF), c0=M.get(t-(k+1)*TF); if(!c1||!c0)return null; const d=c1.c-c0.c; if(d>0)su+=d; else sd+=-d; }
    const den=su+sd; return den===0?0:100*(su-sd)/den; };
  const OBs=[50,40];
  const mk=()=>({is:[],oos:[]});
  const V={raw:mk()}; for(const ob of OBs){ V['i'+ob]=mk(); V['i'+ob+'H']=mk(); V['i'+ob+'L']=mk(); V['w'+ob]=mk(); }
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+TF),A=M.get(t-TF); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const win = dir==='LOWER'?(nxt.c<B.c):(nxt.c>B.c); const bk=t>=split?'oos':'is';
      V.raw[bk].push(win);
      const cmo=cmoAt(M,t); if(cmo==null)continue;
      const H=dir==='HIGHER';
      // window: CMO over last W candles must not have entered the zone
      let wvals=[]; let okW=true; for(let k=0;k<W;k++){ const v=cmoAt(M,t-k*TF); if(v==null){okW=false;break;} wvals.push(v); }
      for(const ob of OBs){
        const instOk = H ? (cmo <= ob) : (cmo >= -ob);   // HIGHER not overbought / LOWER not oversold
        if(instOk){ V['i'+ob][bk].push(win); (H?V['i'+ob+'H']:V['i'+ob+'L'])[bk].push(win); }
        if(okW){ const winOk = H ? wvals.every(v=>v<=ob) : wvals.every(v=>v>=-ob); if(winOk) V['w'+ob][bk].push(win); }
      }
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length;return{wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(is,oo)=>{if(oo.n<100)return '· (n<100)'; return (oo.wr>=BE+1&&is.wr>=BE)?'✅':(is.wr>=50&&oo.wr>=50?'~ >50 <BE':'❌');};
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);console.log(`  ${label.padEnd(28)} ${fmt(all).padEnd(19)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)} ${verdict(is,oo)}`);};
  console.log(`\n======= FCB + CMO(9) "not in zone" gate · ${days.toFixed(1)}d · ${total} bars · BE ~${BE}% · IS/OOS =======\n`);
  console.log(`  variant                      all WR              /day   in-sample           out-of-sample       verdict`);
  row('raw FCB (no gate)', V.raw);
  for(const ob of OBs){
    console.log(`  --- OB/OS band = ±${ob} ---`);
    row(`inst H<=${ob} / L>=-${ob}`, V['i'+ob]);
    row('   inst HIGHER', V['i'+ob+'H']);
    row('   inst LOWER', V['i'+ob+'L']);
    row(`win(${W}) never touched ±${ob}`, V['w'+ob]);
  }
  console.log(`\n  Rule: HIGHER only if CMO NOT overbought (<= +OB) · LOWER only if CMO NOT oversold (>= -OB). inst = at fade candle; win = none of last ${W}. ✅ = OOS>=BE+1 & IS>=BE.\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
