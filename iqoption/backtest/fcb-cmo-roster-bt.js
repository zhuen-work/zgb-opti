// CMO gate on/off decision on the ACTUAL digital roster (user 2026-07-03). Digital = 1-min settlement (nxt.c vs fade close B.c).
// Compares raw FCB vs CMO(9) not-in-zone gate (HIGHER only if CMO<=+OB, LOWER only if CMO>=-OB) at OB in {50,40}. IS/OOS.
const { chromium } = require('playwright-core');
const ASSETS = {1383:'USDINR',2127:'EOSUSD',2155:'DASHUSD',2168:'NEARUSD',2181:'EURTHB',2201:'NOKJPY',2298:'USDBRL',2304:'LABUBUUSD',2323:'URANIUM',2402:'MU',2404:'GEV',2438:'USDCLP',2448:'HYPE'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120), N=9, BLOCKS=Number(process.env.BLOCKS||24), BE=53.2;
const OBs=[50,40];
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
  await new Promise(r=>setTimeout(r,14000));
  let tMin=Infinity,tMax=-Infinity,total=0; const per={}; for(const id of IDS){const M=got[id];per[id]=M?M.size:0;if(!M)continue;total+=M.size;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*TF;
      if(up==null){const a=M.get(j),a1=M.get(j-TF),a2=M.get(j-2*TF),p1=M.get(j+TF),p2=M.get(j+2*TF); if(a&&a1&&a2&&p1&&p2&&a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi)up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-TF),a2=M.get(j-2*TF),p1=M.get(j+TF),p2=M.get(j+2*TF); if(a&&a1&&a2&&p1&&p2&&a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo)lo=a.lo;}
    } return {up,lo}; };
  const cmoAt=(M,t)=>{ let su=0,sd=0; for(let k=0;k<N;k++){ const c1=M.get(t-k*TF), c0=M.get(t-(k+1)*TF); if(!c1||!c0)return null; const d=c1.c-c0.c; if(d>0)su+=d; else sd+=-d; } const den=su+sd; return den===0?0:100*(su-sd)/den; };
  const mk=()=>({is:[],oos:[]});
  const V={raw:mk()}; for(const ob of OBs){ V['i'+ob]=mk(); }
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
      const cmo=cmoAt(M,t); if(cmo==null)continue; const H=dir==='HIGHER';
      for(const ob of OBs){ const ok = H ? (cmo<=ob) : (cmo>=-ob); if(ok) V['i'+ob][bk].push(win); }
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length;return{wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(is,oo)=>{if(oo.n<80)return '(n<80)'; return (oo.wr>=BE&&is.wr>=BE)?'✅ clears BE':(is.wr>=50&&oo.wr>=50?'~>50 <BE':'❌ <50')};
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);console.log(`  ${label.padEnd(22)} ${fmt(all).padEnd(20)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)} ${verdict(is,oo)}`);};
  console.log(`\n===== FCB + CMO gate DECISION · DIGITAL ROSTER (1-min) · ${days.toFixed(1)}d · ${total} bars · BE ~${BE}% =====`);
  console.log(`  assets: ${IDS.filter(id=>per[id]).map(id=>ASSETS[id]+'('+per[id]+')').join(' ')}\n`);
  console.log(`  variant                all WR               /day  in-sample           out-of-sample       verdict`);
  row('raw FCB (CMO OFF)', V.raw);
  for(const ob of OBs) row(`CMO gate ±${ob} (ON)`, V['i'+ob]);
  const rawAll=wr([...V.raw.is,...V.raw.oos]), g50=wr([...V.i50.is,...V.i50.oos]);
  console.log(`\n  → CMO±50 vs raw: ${(g50.wr-rawAll.wr>=0?'+':'')}${(g50.wr-rawAll.wr).toFixed(1)}pp WR, keeps ${(100*g50.n/rawAll.n).toFixed(0)}% of trades. ${g50.wr>rawAll.wr+0.3?'CMO gate helps':g50.wr<rawAll.wr-0.3?'CMO gate HURTS':'CMO gate ~neutral'}.\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
