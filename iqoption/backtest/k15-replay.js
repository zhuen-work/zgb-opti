// REPLAY: would K=1.5 floor recover or wipe? Start $418.66, streak 0. Walk forward through the actual candle
// stream from the wipe entry; each time FLAT, take the best qualifying breakout (K>=1.5, exhaust 3, run3, body>=1);
// settle vs M.get(t+60).c; run the real L5 ladder (base=0.064*floor(bal/2.5), MULT 2.15, all-in@streak4, KILL@5).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 2045:'FR40', 2048:'AUS200', 2186:'USD/ARS', 2188:'USD/DOP', 2299:'USD/COP', 2432:'USD/MYR', 2434:'USD/VND', 2452:'OpenAI' };
const PAYOUT = id => id===2452 ? 0.94 : 0.88;
const IDS = Object.keys(ASSETS).map(Number);
const N=20, FLOOR=1.5, K_EXHAUST=3.0, BODY_MIN=1.0, UNIT=0.064, MULT=2.15, TIER=2.5, MAXLS=5;
const roundCent=x=>Math.round(x*100)/100, floorCent=x=>Math.floor(x*100)/100;
const START_BAL = 418.66;
const START_MA = {id:2434, ma:26307.177};  // first wipe loss (USD/VND) — locate replay start
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages = b.contexts().flatMap(c => c.pages()); const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const got = {}; const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl = e.response && e.response.payloadData; if (typeof pl !== 'string') return; let p; try { p = JSON.parse(pl); } catch { return; } if (p.name === 'candles' && p.msg && Array.isArray(p.msg.candles)) { const id = reqMap[p.request_id]; if (id == null) return; if (!got[id]) got[id] = new Map(); for (const c of p.msg.candles) if (c.to - c.from === 60) got[id].set(c.from, { o:c.open, c:c.close }); } });
  await page.evaluate(() => { if (!window.__btHooked) { const O = WebSocket.prototype.send; WebSocket.prototype.send = function (d) { try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__btsock = this; } catch (e) {} return O.call(this, d); }; window.__btHooked = true; } }).catch(() => {});
  for (let i = 0; i < 30; i++) { const ok = await page.evaluate(() => !!(window.__btsock && window.__btsock.readyState === 1)); if (ok) break; await new Promise(r => setTimeout(r, 1000)); }
  let rn=0;
  for (let blk=0; blk<2; blk++) { const to=Math.floor(Date.now()/1000)-blk*36000;
    for (const id of IDS) { const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o => { const s=window.__btsock; if (s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to, count:600, only_closed:true } } });
      await new Promise(r => setTimeout(r,110)); } }
  await new Promise(r => setTimeout(r,6000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const colour=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const runLen=(M,t,want)=>{let r=0;for(let k=0;;k++){const cd=M.get(t-k*60);if(!cd)break;if(colour(cd)===want)r++;else break;}return r;};
  const fmt=u=>new Date(u*1000).toISOString().slice(11,16);
  // locate start time
  const M0=got[START_MA.id]; let startT=null,be=1e9; for(const[t]of M0){const s=stats(M0,t);if(!s)continue;const e=Math.abs(s.mean-START_MA.ma);if(e<be){be=e;startT=t;}}
  let maxT=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const t of M.keys())if(t>maxT)maxT=t;}
  // signal at exact candle close t
  const sigAt=(t)=>{ const out=[];
    for(const id of IDS){const M=got[id];if(!M)continue;const cd=M.get(t),c2=M.get(t-60),nxt=M.get(t+60);const s=stats(M,t);
      if(!cd||!c2||!nxt||!s||s.sd<=0||nxt.c===cd.c)continue;
      const D=Math.abs(cd.c-s.mean)/s.sd; const dir=cd.c>s.mean?'HIGHER':'LOWER';
      if(D<FLOOR||D>=K_EXHAUST)continue;
      const want=dir==='HIGHER'?'G':'R'; if(runLen(M,t,want)!==3)continue;
      const b1=Math.abs(cd.c-cd.o),b2=Math.abs(c2.c-c2.o); const ratio=b2>0?b1/b2:(b1>0?99:1);
      if(ratio<BODY_MIN)continue;
      out.push({id,name:ASSETS[id],dir,D,win:(dir==='HIGHER')===(nxt.c>cd.c)});
    }
    out.sort((a,b)=>b.D-a.D || PAYOUT(b.id)-PAYOUT(a.id)); return out[0]||null; };
  let bal=START_BAL, ls=0, stake=roundCent(UNIT*Math.floor(bal/TIER));
  console.log(`\n=== K=1.5 REPLAY from wipe entry · start $${bal.toFixed(2)}, streak 0, base $${stake.toFixed(2)} ===\n`);
  console.log(`  time   asset    dir     K     stake     result   bal       streak`);
  let T=startT, placed=0, recovered=false, wiped=false;
  while (T<=maxT) {
    const sig=sigAt(T);
    if(!sig){ T+=60; continue; }
    placed++;
    let line;
    if(sig.win){ const placed=stake; const pnl=roundCent(stake*PAYOUT(sig.id)); bal=roundCent(bal+pnl); const wasStreak=ls; ls=0; stake=roundCent(UNIT*Math.floor(bal/TIER));
      line=`  ${fmt(T)}  ${sig.name.padEnd(7)} ${sig.dir.padEnd(6)} ${sig.D.toFixed(2)}  $${String(placed).padEnd(7)}  🟢 +$${pnl.toFixed(2).padEnd(6)} $${bal.toFixed(2).padStart(7)}  ${wasStreak}→0`;
      if(wasStreak>0){ recovered=true; console.log(line); console.log(`\n  ✅ RECOVERED — win cleared the ${wasStreak}-loss streak at ${fmt(T)}. bal $${bal.toFixed(2)}\n`); break; }
    } else { bal=roundCent(bal-stake); ls++; const st0=stake;
      if(ls>=MAXLS){ console.log(`  ${fmt(T)}  ${sig.name.padEnd(7)} ${sig.dir.padEnd(6)} ${sig.D.toFixed(2)}  $${String(st0).padEnd(7)}  🔴 -$${st0.toFixed(2).padEnd(6)} $${bal.toFixed(2).padStart(7)}  →${ls} 💀`);
        wiped=true; console.log(`\n  💀 WIPED — ${ls} consecutive losses (KILL-SWITCH). bal $${bal.toFixed(2)}\n`); break; }
      stake=(ls>=MAXLS-1)?floorCent(bal):roundCent(stake*MULT);
      console.log(`  ${fmt(T)}  ${sig.name.padEnd(7)} ${sig.dir.padEnd(6)} ${sig.D.toFixed(2)}  $${String(st0).padEnd(7)}  🔴 -$${st0.toFixed(2).padEnd(6)} $${bal.toFixed(2).padStart(7)}  →${ls}`);
    }
    T+=60;
  }
  if(!recovered && !wiped) console.log(`\n  ⏳ INCONCLUSIVE — data ended at ${fmt(maxT)} with streak ${ls}, bal $${bal.toFixed(2)} (${placed} trades placed). Need more forward candles.\n`);
  function stake0(x){return x;}
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
