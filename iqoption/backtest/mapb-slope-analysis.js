// MA10 slope-angle analysis for the ma-pullback trades TAKEN (user 2026-07-07). Reads prev-candle-log.jsonl for the
// actual trades (asset, dir, result, ts), reconstructs MA10 slope at entry (MA10 now vs MA10 MAPB_SLOPE_LB=3 candles back)
// from candle history, expresses it as bps/candle in the trade direction (+ = MA sloping WITH the trade), and compares wins vs losses.
const { chromium } = require('playwright-core');
const fs = require('fs'); const path = require('path');
const FAST = 10, LB = 3, TF = 60;
const LOGS = path.join(__dirname, '..', 'logs');
// 1) trades taken (recent ma-pullback = OTC assets); take last N OTC-asset entries
const lines = fs.readFileSync(path.join(LOGS, 'prev-candle-log.jsonl'), 'utf8').trim().split('\n');
let trades = lines.map(l => { try { return JSON.parse(l); } catch { return null; } }).filter(Boolean)
  .filter(t => /-OTC$/.test(t.asset) && t.result && t.dir);
trades = trades.slice(-Number(process.env.N || 60));   // today's ma-pullback run
const assets = [...new Set(trades.map(t => t.asset))];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const id2candles = {}; const reqMap = {}; let name2id = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; }
    if (p.name === 'initialization-data' && p.msg && p.msg.blitz && p.msg.blitz.actives) { for (const [id, a] of Object.entries(p.msg.blitz.actives)) { const nm = String(a.name || a.ticker || '').replace(/^front\./, ''); if (nm) name2id[nm] = Number(id); } }
    if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!id2candles[id]) id2candles[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === TF) id2candles[id].set(c.from, c.close); }
  });
  const send = o => page.evaluate(x => { const s = window.__iqsock; if (s && s.readyState === 1) s.send(JSON.stringify(x)); }, o).catch(()=>{});
  await page.evaluate(()=>{if(!window.__pr){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode/i.test(this.url||''))window.__iqsock=this;}catch(e){}return O.call(this,d);};window.__pr=true;}}).catch(()=>{});
  await new Promise(r=>setTimeout(r,1000));
  for (let t=0; t<20 && !Object.keys(name2id).length; t++){ await send({name:'sendMessage',request_id:'bi'+t,msg:{name:'get-initialization-data',version:'3.0',body:{}}}); await new Promise(r=>setTimeout(r,1000)); }
  // 2) fetch candles for each traded asset (cover today)
  let rid=0; const now = Math.floor(Date.now()/1000);
  for (const nm of assets) { const id = name2id[nm]; if (id==null){ continue; } for (let blk=0; blk<3; blk++){ const r='c'+(++rid); reqMap[r]=id; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:TF,to:now-blk*36000,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,50)); } }
  await new Promise(r=>setTimeout(r,9000));
  // 3) compute slope per trade
  const ma10 = (M, endFrame) => { let s=0; for (let k=0;k<FAST;k++){ const v=M.get(endFrame-k*TF); if (v==null) return null; s+=v; } return s/FAST; };
  const out = [];
  for (const t of trades) { const id = name2id[t.asset]; const M = id2candles[id]; if (!M){ out.push({...t, slope:null}); continue; }
    const entrySec = Math.floor(new Date(t.ts).getTime()/1000) - 60;            // entry ≈ resolution ts − 60s (blitz 60s)
    const lastClosed = Math.floor(entrySec/TF)*TF - TF;                          // last CLOSED candle before the forming entry candle
    const now10 = ma10(M, lastClosed), prev10 = ma10(M, lastClosed - LB*TF);
    if (now10==null || prev10==null || prev10===0){ out.push({...t, slope:null}); continue; }
    const rawPctPerCandle = (now10 - prev10)/prev10/LB*10000;                    // bps per candle
    const dirSigned = t.dir==='HIGHER' ? rawPctPerCandle : -rawPctPerCandle;     // + = MA slopes WITH the trade
    out.push({...t, slope: dirSigned, ma10:now10 });
  }
  const wins = out.filter(t=>t.result==='WIN' && t.slope!=null).map(t=>t.slope);
  const loss = out.filter(t=>t.result==='LOSS' && t.slope!=null).map(t=>t.slope);
  const stat = a => { if(!a.length) return {n:0}; const s=[...a].sort((x,y)=>x-y); const mean=a.reduce((x,y)=>x+y,0)/a.length; const med=s[Math.floor(s.length/2)]; return {n:a.length, mean, med, min:s[0], max:s[s.length-1]}; };
  const W=stat(wins), L=stat(loss);
  console.log(`\n===== MA10 slope (bps/candle, + = sloping WITH the trade) · ma-pullback trades taken · ${out.filter(t=>t.slope!=null).length}/${out.length} reconstructed =====\n`);
  console.log(`  outcome   n    mean     median   min      max`);
  console.log(`  WIN      ${String(W.n).padStart(3)}  ${W.n?W.mean.toFixed(2).padStart(7):'   -'}  ${W.n?W.med.toFixed(2).padStart(7):'   -'}  ${W.n?W.min.toFixed(2).padStart(7):'   -'}  ${W.n?W.max.toFixed(2).padStart(7):'   -'}`);
  console.log(`  LOSS     ${String(L.n).padStart(3)}  ${L.n?L.mean.toFixed(2).padStart(7):'   -'}  ${L.n?L.med.toFixed(2).padStart(7):'   -'}  ${L.n?L.min.toFixed(2).padStart(7):'   -'}  ${L.n?L.max.toFixed(2).padStart(7):'   -'}`);
  console.log(`\n  per-trade (most recent last):`);
  for (const t of out) console.log(`   ${t.result==='WIN'?'🟢':'🔴'} ${t.asset.padEnd(13)} ${t.dir.padEnd(6)} slope ${t.slope!=null?(t.slope>=0?'+':'')+t.slope.toFixed(2)+' bps/c':'  (no candles)'}${t.slope!=null&&t.slope<0?'  ⚠️ MA sloped AGAINST':''}`);
  console.log(`\n  Read: + = MA10 sloping WITH the trade at entry (steeper = stronger trend). If WIN mean ≈ LOSS mean, slope angle does NOT separate outcomes.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
