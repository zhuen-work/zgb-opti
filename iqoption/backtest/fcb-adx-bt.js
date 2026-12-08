// FCB + ADX gate (user 2026-06-30): HIGHER valid only if +DI>ADX; LOWER only if -DI>ADX (Wilder ADX-14). Replaces the MA gate.
// Also tests context variants (ADX>20 trend filter, +DI vs -DI crossover) + the rejected set as a reversal probe. Temporal IS/OOS.
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const LOOK = Number(process.env.FCB_LOOKBACK||120), P = Number(process.env.FCB_ADX_PERIOD||14), WARM = Number(process.env.FCB_ADX_WARMUP||100);
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2, MARGIN=1.0, MINSAMP=150;
function wilderADX(highs,lows,closes,period){ const L=highs.length; if(L<2*period+1)return null;
  const TR=[],PDM=[],MDM=[];
  for(let i=1;i<L;i++){ const up=highs[i]-highs[i-1],down=lows[i-1]-lows[i];
    PDM.push((up>down&&up>0)?up:0); MDM.push((down>up&&down>0)?down:0);
    TR.push(Math.max(highs[i]-lows[i],Math.abs(highs[i]-closes[i-1]),Math.abs(lows[i]-closes[i-1]))); }
  if(TR.length<2*period)return null;
  let trS=0,pdmS=0,mdmS=0; for(let i=0;i<period;i++){trS+=TR[i];pdmS+=PDM[i];mdmS+=MDM[i];}
  const calc=()=>{const pDI=trS===0?0:100*pdmS/trS,mDI=trS===0?0:100*mdmS/trS,den=pDI+mDI;return{pDI,mDI,dx:den===0?0:100*Math.abs(pDI-mDI)/den};};
  const dx=[]; let cur=calc(); dx.push(cur.dx);
  for(let i=period;i<TR.length;i++){trS=trS-trS/period+TR[i];pdmS=pdmS-pdmS/period+PDM[i];mdmS=mdmS-mdmS/period+MDM[i];cur=calc();dx.push(cur.dx);}
  if(dx.length<period)return null; let adx=0; for(let i=0;i<period;i++)adx+=dx[i]; adx/=period;
  for(let i=period;i<dx.length;i++)adx=(adx*(period-1)+dx[i])/period;
  return {adx,plusDI:cur.pDI,minusDI:cur.mDI}; }
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__fa){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__fasock=this;}catch(e){}return O.call(this,d);};window.__fa=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__fasock&&window.__fasock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__fasock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; for(const id of IDS){const r='x'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,40)); }}
  await new Promise(r=>setTimeout(r,12000));
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*60;
      if(up==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(a&&a1&&a2&&p1&&p2&&a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi)up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-60),a2=M.get(j-120),p1=M.get(j+60),p2=M.get(j+120); if(a&&a1&&a2&&p1&&p2&&a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo)lo=a.lo;}
    } return {up,lo}; };
  const adxAt=(M,t)=>{ const hi=[],lo=[],cl=[]; for(let k=WARM-1;k>=0;k--){const x=M.get(t-k*60); if(!x)return null; hi.push(x.hi);lo.push(x.lo);cl.push(x.c);} return wilderADX(hi,lo,cl,P); };
  const mk=()=>({is:[],oos:[]}); const V={base:mk(),rule:mk(),ruleRej:mk(),adx20:mk(),dicross:mk()};
  for(const id of IDS){ const M=got[id]; if(!M)continue;
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+60),A=M.get(t-60); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const a=adxAt(M,t); if(!a)continue;
      const win = dir==='LOWER' ? (nxt.c<B.c) : (nxt.c>B.c); const bk = t>=split?'oos':'is';
      V.base[bk].push(win);
      const rule = dir==='HIGHER' ? (a.plusDI>a.adx) : (a.minusDI>a.adx);
      (rule?V.rule:V.ruleRej)[bk].push(win);
      if(a.adx>20) V.adx20[bk].push(win);
      const cross = dir==='HIGHER' ? (a.plusDI>a.minusDI) : (a.minusDI>a.plusDI);
      if(cross) V.dicross[bk].push(win);
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length; return {wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(is,oo,rev=false)=>{const I=rev?{wr:100-is.wr,n:is.n}:is,O=rev?{wr:100-oo.wr,n:oo.n}:oo; if(O.n<MINSAMP)return '· (n<'+MINSAMP+')'; return (O.wr>=BE+MARGIN&&I.wr>=BE)?'✅ +'+(O.wr-BE).toFixed(1):'❌ best '+Math.max(oo.wr,100-oo.wr).toFixed(1);};
  const row=(label,v,rev=false)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]); console.log(`  ${label.padEnd(28)} ${fmt(all).padEnd(18)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)} ${verdict(is,oo,rev)}`);};
  console.log(`\n================ FCB + ADX(${P}) gate · warmup ${WARM} · ${days.toFixed(1)}d · BE ${BE}% · temporal IS/OOS ================\n`);
  console.log(`  variant                      all WR             /day   in-sample           out-of-sample       verdict`);
  row('FCB baseline (all)', V.base);
  row('+ RULE: +DI/-DI > ADX', V.rule);
  row('+ ADX>20 (trend)', V.adx20);
  row('+ DI cross (dir>opp DI)', V.dicross);
  console.log(`  --- rejected set (probe reversal) ---`);
  row('RULE-rejected → bet REV', V.ruleRej, true);
  console.log('\n  ✅ = bet clears BE+1pp in BOTH IS & OOS, OOS n>=150. RULE = your exact ADX gate.');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
