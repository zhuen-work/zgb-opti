// MA10-touch vs MA14-touch comparison for the ma-pullback strategy over TODAY's candles (user 2026-07-07).
// Reconstructs the pullback entry (uptrend MAfast>MA20, price touches MAfast from above on a RED fade candle -> HIGHER;
// mirror LOWER) on the assets actually traded today, for MAfast in {10,14}. Exit proxy = next-candle close (blitz 60s from
// a mid-candle touch). Calibrate: the MA10 number should land near today's real 44.6% WR.
const { chromium } = require('playwright-core');
const fs=require('fs'), path=require('path'); const TF=60, SLOW=20, LOGS=path.join(__dirname,'..','logs');
const lines=fs.readFileSync(path.join(LOGS,'prev-candle-log.jsonl'),'utf8').trim().split('\n');
const traded=[...new Set(lines.map(l=>{try{return JSON.parse(l);}catch{return null;}}).filter(Boolean).filter(t=>/-OTC$/.test(t.asset)).slice(-60).map(t=>t.asset))];
const sma=(a,n,end)=>{ if(end-n+1<0)return null; let s=0; for(let i=end-n+1;i<=end;i++){ if(a[i]==null)return null; s+=a[i]; } return s/n; };
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand={}, reqMap={}; let name2id={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='initialization-data'&&p.msg&&p.msg.blitz&&p.msg.blitz.actives){for(const[id,a]of Object.entries(p.msg.blitz.actives)){const nm=String(a.name||a.ticker||'').replace(/^front\./,'');if(nm)name2id[nm]=Number(id);}}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(id==null)return;if(!cand[id])cand[id]=new Map();for(const c of p.msg.candles)if(c.to-c.from===TF)cand[id].set(c.from,{o:c.open,c:c.close,hi:c.max!=null?c.max:c.high,lo:c.min!=null?c.min:c.low});}});
  const send=o=>page.evaluate(x=>{const s=window.__iqsock;if(s&&s.readyState===1)s.send(JSON.stringify(x));},o).catch(()=>{});
  await page.evaluate(()=>{if(!window.__pr){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode/i.test(this.url||''))window.__iqsock=this;}catch(e){}return O.call(this,d);};window.__pr=true;}}).catch(()=>{});
  await new Promise(r=>setTimeout(r,1000));
  for(let t=0;t<20&&!Object.keys(name2id).length;t++){await send({name:'sendMessage',request_id:'bi'+t,msg:{name:'get-initialization-data',version:'3.0',body:{}}});await new Promise(r=>setTimeout(r,1000));}
  let rid=0; const now=Math.floor(Date.now()/1000);
  for(const nm of traded){const id=name2id[nm];if(id==null)continue;for(let blk=0;blk<2;blk++){const r='c'+(++rid);reqMap[r]=id;await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:TF,to:now-blk*36000,count:600,only_closed:true}}});await new Promise(z=>setTimeout(z,50));}}
  await new Promise(r=>setTimeout(r,8000));
  // last ~11h window (today's ma-pullback run)
  const cutoff = now - 11*3600;
  function run(FAST,SLOW){ let W=0,L=0;
    for(const nm of traded){ const id=name2id[nm]; const M=cand[id]; if(!M)continue;
      const frames=[...M.keys()].sort((a,b)=>a-b); const closes=frames.map(f=>M.get(f).c);
      for(let i=SLOW+1;i<frames.length-1;i++){ const f=frames[i]; if(f<cutoff)continue; const cur=M.get(f);
        const maF=sma(closes,FAST,i-1), maS=sma(closes,SLOW,i-1); if(maF==null||maS==null)continue;   // MAs from CLOSED candles (up to i-1)
        const prevClose=closes[i-1]; const red=cur.c<cur.o, green=cur.c>cur.o; const exit=M.get(frames[i+1]); if(!exit)continue;
        // HIGHER: uptrend, prev price above MAfast, this candle dips to touch it (lo<=maF) on a RED fade
        if(maF>maS && prevClose>maF && cur.lo<=maF && red){ (exit.c>maF?W++:L++); continue; }
        // LOWER: downtrend, prev price below MAfast, this candle pops up to touch it (hi>=maF) on a GREEN fade
        if(maF<maS && prevClose<maF && cur.hi>=maF && green){ (exit.c<maF?W++:L++); continue; }
      }
    }
    return {W,L,n:W+L,wr:W+L?100*W/(W+L):0};
  }
  const combos=[[10,20],[14,20],[20,40],[20,30],[20,50]];
  const res=combos.map(([f,sl])=>({f,sl,...run(f,sl)}));
  console.log(`\n===== MA-fast touch: MA10 vs MA14 · ma-pullback reconstruction · today (~11h, ${traded.length} assets) =====`);
  console.log(`  (calibration: MA10 here should land near today's real 44.6% taken-trade WR)\n`);
  for(const r of res) console.log(`  MA${String(r.f).padEnd(2)} touch / MA${r.sl} trend   ${r.wr.toFixed(1)}%  (${r.W}/${r.n})   ${(r.n/11).toFixed(0)}/h`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
