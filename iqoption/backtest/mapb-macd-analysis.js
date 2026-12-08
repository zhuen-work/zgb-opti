// MACD-gate check on the ma-pullback trades TAKEN (user 2026-07-07). Gate = at the fade/entry candle the MACD(12,26,9)
// histogram must point WITH the trade (HIGHER: hist>0 / bullish, LOWER: hist<0 / bearish) — i.e. no crossover against entry.
// Reconstructs MACD at each taken trade's entry from candle history and compares WR: aligned (passes gate) vs against.
const { chromium } = require('playwright-core');
const fs = require('fs'); const path = require('path');
const TF = 60; const LOGS = path.join(__dirname, '..', 'logs');
const lines = fs.readFileSync(path.join(LOGS, 'prev-candle-log.jsonl'), 'utf8').trim().split('\n');
let trades = lines.map(l=>{try{return JSON.parse(l);}catch{return null;}}).filter(Boolean).filter(t=>/-OTC$/.test(t.asset)&&t.result&&t.dir).slice(-Number(process.env.N||60));
const assets = [...new Set(trades.map(t=>t.asset))];
const ema = (arr,n) => { const k=2/(n+1); let e=arr[0]; const o=[e]; for(let i=1;i<arr.length;i++){e=arr[i]*k+e*(1-k);o.push(e);} return o; };
const macdHist = closes => { if (closes.length<35) return null; const e12=ema(closes,12),e26=ema(closes,26); const ml=closes.map((_,i)=>e12[i]-e26[i]); const sig=ema(ml,9); return ml[ml.length-1]-sig[sig.length-1]; };
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand={}, reqMap={}; let name2id={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='initialization-data'&&p.msg&&p.msg.blitz&&p.msg.blitz.actives){for(const[id,a]of Object.entries(p.msg.blitz.actives)){const nm=String(a.name||a.ticker||'').replace(/^front\./,'');if(nm)name2id[nm]=Number(id);}}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(id==null)return;if(!cand[id])cand[id]=new Map();for(const c of p.msg.candles)if(c.to-c.from===TF)cand[id].set(c.from,c.close);}});
  const send=o=>page.evaluate(x=>{const s=window.__iqsock;if(s&&s.readyState===1)s.send(JSON.stringify(x));},o).catch(()=>{});
  await page.evaluate(()=>{if(!window.__pr){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode/i.test(this.url||''))window.__iqsock=this;}catch(e){}return O.call(this,d);};window.__pr=true;}}).catch(()=>{});
  await new Promise(r=>setTimeout(r,1000));
  for(let t=0;t<20&&!Object.keys(name2id).length;t++){await send({name:'sendMessage',request_id:'bi'+t,msg:{name:'get-initialization-data',version:'3.0',body:{}}});await new Promise(r=>setTimeout(r,1000));}
  let rid=0; const now=Math.floor(Date.now()/1000);
  for(const nm of assets){const id=name2id[nm];if(id==null)continue;for(let blk=0;blk<3;blk++){const r='c'+(++rid);reqMap[r]=id;await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:TF,to:now-blk*36000,count:600,only_closed:true}}});await new Promise(z=>setTimeout(z,50));}}
  await new Promise(r=>setTimeout(r,9000));
  let aligned={W:0,L:0}, against={W:0,L:0}, nrec=0;
  for(const t of trades){const id=name2id[t.asset];const M=cand[id];if(!M)continue;
    const entrySec=Math.floor(new Date(t.ts).getTime()/1000)-60; const lastClosed=Math.floor(entrySec/TF)*TF-TF;
    const closes=[]; for(let f=lastClosed-80*TF; f<=lastClosed; f+=TF){const v=M.get(f); if(v!=null)closes.push(v);}
    const h=macdHist(closes); if(h==null)continue; nrec++;
    const alignedDir = t.dir==='HIGHER' ? h>0 : h<0;
    const bucket = alignedDir?aligned:against; bucket[t.result==='WIN'?'W':'L']++;
  }
  const wr=o=>{const n=o.W+o.L;return n?`${(100*o.W/n).toFixed(1)}% (${o.W}/${n})`:'-';};
  const all={W:aligned.W+against.W,L:aligned.L+against.L};
  console.log(`\n===== MACD(12,26,9) gate on ma-pullback trades taken · ${nrec} reconstructed =====`);
  console.log(`  Gate = at the fade candle, MACD histogram points WITH the trade (no crossover against entry)\n`);
  console.log(`  ALL trades              ${wr(all)}`);
  console.log(`  MACD ALIGNED (passes)   ${wr(aligned)}   ← trades the gate would KEEP`);
  console.log(`  MACD AGAINST (skipped)  ${wr(against)}   ← trades the gate would DROP`);
  const aN=aligned.W+aligned.L, gN=all.W+all.L;
  console.log(`\n  gate keeps ${aN}/${gN} (${gN?(100*aN/gN).toFixed(0):0}%) of trades. ${aN&&against.W+against.L? (100*aligned.W/aN - 100*all.W/gN >= 2 ? 'MACD gate HELPS (+'+(100*aligned.W/aN-100*all.W/gN).toFixed(1)+'pp vs all)' : Math.abs(100*aligned.W/aN-100*all.W/gN)<2?'MACD gate ~NEUTRAL':'MACD gate HURTS') : ''}\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
