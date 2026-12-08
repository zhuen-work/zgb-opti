// FCB + KDJ(9,3,3) directional gate (user 2026-07-01): replace the ADX gate with — on the FADE candle —
// HIGHER valid iff K > D AND K > J ; LOWER (mirror) iff K < D AND K < J.
// ⚠️ Under standard J=3K-2D, "K>D & K>J" is impossible (K>D ⟹ J>K). So we compute BOTH J conventions and report
// signal counts + WR for each, vs raw FCB, IS/OOS — to see which convention makes the rule fire (and whether it helps).
const { chromium } = require('playwright-core');
const ASSETS = {2045:'FR40',2048:'AUS200',1971:'US500',1973:'US30',2050:'EU50',1857:'XAUUSD',1941:'ETH/USD',2270:'BTC/USD',2155:'DASH',2149:'DOT',76:'EUR/USD',78:'USD/CHF',84:'GBP/JPY',1382:'USD/HKD',2119:'CAD/CHF',2113:'AUD/JPY',2130:'AUD/NZD',2123:'USD/SEK'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120);
const N=9, M1=3, M2=3;                      // KDJ(9,3,3)
const BLOCKS=Number(process.env.BLOCKS||24); const BE=53.2;
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===TF){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; got[id].set(c.from,{o:c.open,c:c.close,hi,lo});}}});
  await page.evaluate(()=>{if(!window.__kj){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__kjsock=this;}catch(e){}return O.call(this,d);};window.__kj=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__kjsock&&window.__kjsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__kjsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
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
  // KDJ at candle t: iterate forward over a contiguous window ending at t, seed K=D=50. J_std=3K-2D, J_alt=3D-2K.
  const kdjAt=(M,t)=>{ const WARM=60; let K=50,D=50; let started=false;
    for(let k=WARM-1;k>=0;k--){ const f=t-k*TF;
      // need N candles of history for RSV at f
      let hh=-Infinity,ll=Infinity,ok=true; for(let n=0;n<N;n++){const x=M.get(f-n*TF); if(!x){ok=false;break;} if(x.hi>hh)hh=x.hi; if(x.lo<ll)ll=x.lo;}
      const cur=M.get(f); if(!ok||!cur){ if(started) return null; continue; }
      const rsv = hh===ll ? 50 : 100*(cur.c-ll)/(hh-ll);
      K = (M1-1)/M1*K + rsv/M1; D = (M2-1)/M2*D + K/M2; started=true;
    }
    if(!started) return null; const Js=3*K-2*D, Ja=3*D-2*K; return {K,D,Js,Ja}; };
  // STD J=3K-2D only (user 2026-07-01). Rules on the FADE candle:
  //  lit  = HIGHER iff K>D>J ; LOWER iff K<D<J        (literal — impossible under STD, K is always middle → ~0)
  //  bull = HIGHER iff J>K>D ; LOWER iff J<K<D        (trend-aligned stack ≡ K>D / K<D — the achievable "bullish for HIGHER")
  //  bear = HIGHER iff D>K>J ; LOWER iff D<K<J        (counter stack ≡ K<D / K>D — fade read)
  const V={raw:{is:[],oos:[]}, lit:{is:[],oos:[]}, litHi:{is:[],oos:[]}, litLo:{is:[],oos:[]},
           bull:{is:[],oos:[]}, bullHi:{is:[],oos:[]}, bullLo:{is:[],oos:[]},
           bear:{is:[],oos:[]}, bearHi:{is:[],oos:[]}, bearLo:{is:[],oos:[]}};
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
      const kj=kdjAt(M,t); if(!kj)continue;
      const {K,D,Js}=kj; const J=Js; const H=dir==='HIGHER';
      const lit  = H ? (K>D && D>J) : (K<D && D<J);
      const bull = H ? (J>K && K>D) : (J<K && K<D);
      const bear = H ? (D>K && K>J) : (D<K && K<J);
      if(lit ){ V.lit [bk].push(win); (H?V.litHi :V.litLo )[bk].push(win); }
      if(bull){ V.bull[bk].push(win); (H?V.bullHi:V.bullLo)[bk].push(win); }
      if(bear){ V.bear[bk].push(win); (H?V.bearHi:V.bearLo)[bk].push(win); }
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length;return{wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const verdict=(is,oo)=>{if(oo.n<100)return `· (n<${oo.n<1?1:oo.n})`; return (oo.wr>=BE+1&&is.wr>=BE)?'✅':(is.wr>=50&&oo.wr>=50?'~ >50 <BE':'❌');};
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);console.log(`  ${label.padEnd(26)} ${fmt(all).padEnd(19)} ${((v.is.length+v.oos.length)/days).toFixed(0).padStart(4)}/d  IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)} ${verdict(is,oo)}`);};
  console.log(`\n============ FCB + KDJ(9,3,3) STANDARD (J=3K-2D) gate · ${days.toFixed(1)}d · ${total} bars · BE ~${BE}% · IS/OOS ============\n`);
  console.log(`  variant                    all WR              /day   in-sample           out-of-sample       verdict`);
  row('raw FCB (no gate)', V.raw);
  row('LITERAL K>D>J (H)/K<D<J', V.lit);
  row('  literal HIGHER', V.litHi);
  row('  literal LOWER', V.litLo);
  row('BULL J>K>D (H)/J<K<D', V.bull);
  row('  bull HIGHER', V.bullHi);
  row('  bull LOWER', V.bullLo);
  row('BEAR D>K>J (H)/D<K<J', V.bear);
  row('  bear HIGHER', V.bearHi);
  row('  bear LOWER', V.bearLo);
  console.log(`\n  STANDARD KDJ: J=3K-2D ⟹ K is ALWAYS the middle line (bullish J>K>D · bearish D>K>J). So LITERAL K>D>J = impossible (~0).`);
  console.log(`  BULL = trend-aligned stack for the trade dir (≡ K>D for HIGHER). BEAR = counter/fade stack. ✅ = OOS>=BE+1 & IS>=BE (n>=100).\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
