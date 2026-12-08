// FCB + PSAR filter (user 2026-06-30): "fade candle must not break the PSAR trend."
// LOWER (red break below lower band → green fade): require PSAR still BEARISH (above price) at the fade candle — if the
// green fade flipped SAR up, downtrend broke → reject. HIGHER mirrors (PSAR still BULLISH after the red fade).
// PSAR = 0.02 / 0.02 / 0.2 standard. Tests: baseline, PSAR-INTACT (the filter), PSAR-BROKEN (rejected set → reversal probe),
// and PSAR-INTACT × {USD/SEK,AUD/JPY}. Temporal IS/OOS. PASS = a bet clears BE+1pp in BOTH halves, OOS n>=150.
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
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo,from:c.from});}}});
  await page.evaluate(()=>{if(!window.__fp){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__fpsock=this;}catch(e){}return O.call(this,d);};window.__fp=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__fpsock&&window.__fpsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__fpsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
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
  // Standard Parabolic SAR over contiguous candles (resets across gaps >5min). Returns Map from->{sar,trend(+1 up/-1 down)}.
  const computePSAR=(M)=>{ const cs=[...M.values()].sort((a,b)=>a.from-b.from); const out=new Map();
    let i=0; const af0=0.02,afStep=0.02,afMax=0.2;
    while(i<cs.length){ // segment by contiguity
      let j=i+1; while(j<cs.length && cs[j].from-cs[j-1].from===60) j++;
      const seg=cs.slice(i,j);
      if(seg.length>=2){ let trend=seg[1].c>=seg[0].c?1:-1, af=af0;
        let ep=trend===1?Math.max(seg[0].hi,seg[1].hi):Math.min(seg[0].lo,seg[1].lo);
        let sar=trend===1?Math.min(seg[0].lo,seg[1].lo):Math.max(seg[0].hi,seg[1].hi);
        out.set(seg[0].from,{sar,trend}); out.set(seg[1].from,{sar,trend});
        for(let k=2;k<seg.length;k++){ const h=seg[k].hi,l=seg[k].lo; let nsar=sar+af*(ep-sar);
          if(trend===1){ nsar=Math.min(nsar,seg[k-1].lo,seg[k-2].lo);
            if(l<nsar){trend=-1;nsar=ep;ep=l;af=af0;} else if(h>ep){ep=h;af=Math.min(af+afStep,afMax);} }
          else { nsar=Math.max(nsar,seg[k-1].hi,seg[k-2].hi);
            if(h>nsar){trend=1;nsar=ep;ep=h;af=af0;} else if(l<ep){ep=l;af=Math.min(af+afStep,afMax);} }
          sar=nsar; out.set(seg[k].from,{sar,trend}); }
      }
      i=j;
    }
    return out; };
  const V={base:{is:[],oos:[]}, intact:{is:[],oos:[]}, broken:{is:[],oos:[]}, intactPair:{is:[],oos:[]}};
  for(const id of IDS){ const M=got[id]; if(!M)continue; const name=ASSETS[id]; const PS=computePSAR(M);
    const isPair = (name==='USD/SEK'||name==='AUD/JPY');
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+60),A=M.get(t-60); if(!B||!nxt||!A||nxt.c===B.c)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const win = dir==='LOWER' ? (nxt.c<B.c) : (nxt.c>B.c);
      const bk = t>=split?'oos':'is';
      const ps=PS.get(t); if(!ps)continue;
      const intact = dir==='LOWER' ? (ps.trend===-1) : (ps.trend===1);  // PSAR still on our trend side after the fade
      V.base[bk].push(win);
      (intact?V.intact:V.broken)[bk].push(win);
      if(intact && isPair) V.intactPair[bk].push(win);
    }
  }
  const wr=a=>{const w=a.filter(Boolean).length,n=a.length; return {wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(isA,ooA,rev=false)=>{const is=rev?{wr:100-isA.wr,n:isA.n}:isA, oo=rev?{wr:100-ooA.wr,n:ooA.n}:ooA;
    if(oo.n<MINSAMP)return '· (n<'+MINSAMP+')';
    return (oo.wr>=BE+MARGIN&&is.wr>=BE)?'✅ +'+(oo.wr-BE).toFixed(1):'❌ '+(oo.wr-BE>=0?'+':'')+(oo.wr-BE).toFixed(1);};
  const row=(label,v,rev=false)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);
    console.log(`  ${label.padEnd(26)} ${fmt(all).padEnd(18)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)} ${verdict(is,oo,rev)}`);};
  console.log(`\n================ FCB + PSAR FILTER · ${days.toFixed(1)}d · PSAR 0.02/0.02/0.2 · BE ${BE}% · temporal IS/OOS ================\n`);
  console.log(`  variant                    all WR             /day   in-sample           out-of-sample       verdict`);
  row('FCB baseline (all)', V.base);
  row('+ PSAR intact (FILTER)', V.intact);
  row('+ PSAR intact × SEK/JPY', V.intactPair);
  console.log(`  --- rejected set (probe reversal bet on these) ---`);
  row('PSAR broken → bet REV', V.broken, true);
  console.log('\n  ✅ = bet clears BE+1pp in BOTH IS & OOS, OOS n>=150. "PSAR intact" = the requested filter.');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
