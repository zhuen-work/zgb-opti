// FCB 1-min vs 2-min horizon on the ACTUAL Blitz OTC actives (user 2026-07-03). These are broker-generated
// synthetic books — different process than the real FX/indices the ~50% edge was measured on. Raw FCB (no gate).
const { chromium } = require('playwright-core');
const ASSETS = {2452:'OpenAI-OTC',2451:'Anthropic-OTC',2415:'Coffee-OTC',2443:'SpaceX-OTC',2448:'HYPE-OTC',1971:'SP500-OTC',2149:'DOT-OTC',2298:'USDBRL-OTC',2300:'USDMXN-OTC',2313:'PLTR-OTC',2319:'MAG7-OTC',2414:'Cocoa-OTC',2416:'Cotton-OTC',2417:'Sugar-OTC',2431:'USDSAR-OTC',2432:'USDMYR-OTC',2436:'USDPHP-OTC',1975:'SHIB-OTC',2141:'JUP-OTC',2265:'TRUMP-OTC'};
const IDS = Object.keys(ASSETS).map(Number);
const TF=60, LOOK=Number(process.env.FCB_LOOKBACK||120);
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
  await new Promise(r=>setTimeout(r,14000));
  let tMin=Infinity,tMax=-Infinity,total=0; const perAsset={};
  for(const id of IDS){const M=got[id];if(!M){perAsset[id]=0;continue;}perAsset[id]=M.size;total+=M.size;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const split=tMin+(tMax-tMin)*0.6; const days=((tMax-tMin)/86400)||1;
  const bandsAt=(M,t)=>{ let up=null,lo=null;
    for(let k=2;k<=LOOK&&(up==null||lo==null);k++){ const j=t-k*TF;
      if(up==null){const a=M.get(j),a1=M.get(j-TF),a2=M.get(j-2*TF),p1=M.get(j+TF),p2=M.get(j+2*TF); if(a&&a1&&a2&&p1&&p2&&a.hi>a1.hi&&a.hi>a2.hi&&a.hi>p1.hi&&a.hi>p2.hi)up=a.hi;}
      if(lo==null){const a=M.get(j),a1=M.get(j-TF),a2=M.get(j-2*TF),p1=M.get(j+TF),p2=M.get(j+2*TF); if(a&&a1&&a2&&p1&&p2&&a.lo<a1.lo&&a.lo<a2.lo&&a.lo<p1.lo&&a.lo<p2.lo)lo=a.lo;}
    } return {up,lo}; };
  const mk=()=>({is:[],oos:[]});
  const V={ h1:mk(), h2:mk() };
  const byAsset={};
  for(const id of IDS){ const M=got[id]; if(!M)continue; byAsset[id]={h1:[],h2:[]};
    for(const t of [...M.keys()].sort((a,b)=>a-b)){
      const B=M.get(t),nxt=M.get(t+TF),A=M.get(t-TF),nx2=M.get(t+2*TF); if(!B||!nxt||!A)continue;
      const {up,lo}=bandsAt(M,t); if(up==null&&lo==null)continue;
      let dir=null;
      if(lo!=null && A.c<lo && A.c<A.o && B.c>B.o && B.c<lo) dir='LOWER';
      else if(up!=null && A.c>up && A.c>A.o && B.c<B.o && B.c>up) dir='HIGHER';
      if(!dir)continue;
      const bk=t>=split?'oos':'is';
      if(nxt.c!==B.c){ const w1=dir==='LOWER'?(nxt.c<B.c):(nxt.c>B.c); V.h1[bk].push(w1); byAsset[id].h1.push(w1); }
      if(nx2&&nx2.c!==B.c){ const w2=dir==='LOWER'?(nx2.c<B.c):(nx2.c>B.c); V.h2[bk].push(w2); byAsset[id].h2.push(w2); }
    }
  }
  const wr=arr=>{const w=arr.filter(Boolean).length,n=arr.length;return{wr:n?100*w/n:0,n,w};};
  const fmt=o=>o.n?`${o.wr.toFixed(1)}% (${o.w}/${o.n})`:'  -  ';
  const bes=[{p:0.92,be:100/1.92},{p:0.88,be:100/1.88},{p:0.87,be:100/1.87}];
  const mark=o=>o.n?bes.map(x=>`${(x.p*100)|0}%:${o.wr>=x.be?'✅':'❌'}`).join(' '):'';
  const row=(label,v)=>{const is=wr(v.is),oo=wr(v.oos),all=wr([...v.is,...v.oos]);console.log(`  ${label.padEnd(16)} ${fmt(all).padEnd(20)} IS ${fmt(is).padEnd(18)} OOS ${fmt(oo).padEnd(18)}  ${mark(all)}`);};
  console.log(`\n===== FCB raw · Blitz OTC actives · 1-min vs 2-min · ${days.toFixed(1)}d · ${total} bars =====`);
  console.log(`  assets w/ candles: ${IDS.filter(id=>perAsset[id]>0).length}/${IDS.length} — ${IDS.filter(id=>perAsset[id]>0).map(id=>ASSETS[id]).join(', ')}`);
  console.log(`  no candles: ${IDS.filter(id=>!perAsset[id]).map(id=>ASSETS[id]).join(', ')||'none'}\n`);
  console.log(`  horizon          all WR               in-sample           out-of-sample       BE@payout(92/88/87→52.1/53.2/53.5)`);
  row('1-min', V.h1); row('2-min (Blitz)', V.h2);
  console.log(`\n  --- per-asset 2-min WR (n>=40) ---`);
  IDS.filter(id=>byAsset[id]&&byAsset[id].h2.length>=40).sort((a,b)=>wr(byAsset[b].h2).wr-wr(byAsset[a].h2).wr).forEach(id=>{const o=wr(byAsset[id].h2);console.log(`  ${ASSETS[id].padEnd(16)} ${o.wr.toFixed(1)}% (${o.w}/${o.n})`);});
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
