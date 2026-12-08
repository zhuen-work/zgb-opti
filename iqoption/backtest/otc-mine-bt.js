// OTC / synthetic-asset RNG mining. If a broker-generated series has memory, it shows as: (a) streak
// mean-reversion (after k same-dir candles, next reverses), or (b) a multi-candle pattern that predicts the next.
// Mined per asset over TWO independent windows; a "hit" must deviate from 50% the SAME way in BOTH and clear the
// 53.5% breakeven after CI. Weekend% flags likely-synthetic assets (real FX/indices are closed weekends).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||10);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let curCand=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!curCand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) curCand[id].set(c.from,c.close); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of IDS) c[id]=new Map(); curCand=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='om'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);

  const series = cm => { const arr=[...cm.entries()].sort((a,b)=>a[0]-b[0]); const out=[]; for(let i=1;i<arr.length;i++){ if(arr[i][0]-arr[i-1][0]!==60) continue; const d=arr[i][1]>arr[i-1][1]?1:(arr[i][1]<arr[i-1][1]?-1:0); out.push({from:arr[i][0], d}); } return out; };
  const weekendPct = cm => { let wk=0,tot=0; for(const f of cm.keys()){ tot++; const day=Math.floor(f/86400+4)%7; if(day===0||day===6)wk++; } return tot?wk/tot*100:0; };
  const wr=(W,L)=>{ const N=W+L; return {N,wr:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };

  // (A) streak continuation: after k same-dir candles, does the next continue? per asset, both windows.
  function streak(s,k){ let W=0,L=0; for(let i=k;i<s.length-1;i++){ if(s[i].d===0)continue; let ok=true; for(let j=0;j<k;j++){ if(s[i-j].d===0||s[i-j].d!==s[i].d){ok=false;break;} } if(!ok)continue; const nx=s[i+1].d; if(nx===0)continue; if(nx===s[i].d)W++;else L++; } return {W,L}; }
  console.log(`\n=== OTC RNG MINING · W1 now / W2 ${OOS_OFFSET}d back · breakeven 53.5% ===`);
  console.log(`\n--- asset classification + STREAK continuation (after k same-dir candles -> P(continue)) ---`);
  console.log('asset    | wknd% | k=2 W1/W2        | k=3 W1/W2        | k=4 W1/W2        | hit?');
  console.log('---------|-------|------------------|------------------|------------------|-----');
  const S1={},S2={};
  for(const id of IDS){ S1[id]=series(W1[id]); S2[id]=series(W2[id]); }
  for(const id of IDS){ const s1=S1[id],s2=S2[id]; const cell=(r)=>`${r.wr.toFixed(1)}%(${r.N})`;
    const out=[2,3,4].map(k=>{ const a=wr(...Object.values(streak(s1,k))), b=wr(...Object.values(streak(s2,k)));
      // tradeable if continuation OR reversion clears BE in both, same direction
      const eff1=Math.max(a.wr,100-a.wr),eff2=Math.max(b.wr,100-b.wr),same=Math.sign(a.wr-50)===Math.sign(b.wr-50);
      const hit=same&&eff1-a.ci>53.5&&eff2-b.ci>53.5; return {a,b,hit}; });
    const anyHit=out.some(o=>o.hit);
    console.log(`${ASSETS[id].padEnd(8)} | ${weekendPct(W1[id]).toFixed(0).padStart(4)}% | ${(cell(out[0].a)+'/'+cell(out[0].b)).padEnd(16)} | ${(cell(out[1].a)+'/'+cell(out[1].b)).padEnd(16)} | ${(cell(out[2].a)+'/'+cell(out[2].b)).padEnd(16)} | ${anyHit?'✅':''}`);
  }

  // (B) 3-candle pattern -> P(next up). 8 patterns per asset; report the BEST consistent one + any BE hit.
  console.log(`\n--- best 3-candle pattern per asset (pattern -> next-dir, both windows consistent) ---`);
  console.log('asset    | best pattern  | W1 WR (n)        | W2 WR (n)        | mode  | hit?');
  console.log('---------|---------------|------------------|------------------|-------|-----');
  const pats=[]; for(const a of [-1,1])for(const b2 of [-1,1])for(const c2 of [-1,1]) pats.push([a,b2,c2]);
  const psym=d=>d>0?'U':'D';
  for(const id of IDS){ const s1=S1[id],s2=S2[id];
    function patWR(s,pat){ let W=0,L=0; for(let i=2;i<s.length-1;i++){ if(s[i-2].d!==pat[0]||s[i-1].d!==pat[1]||s[i].d!==pat[2])continue; const nx=s[i+1].d; if(nx===0)continue; if(nx>0)W++;else L++; } return {W,L}; }
    let best=null;
    for(const pat of pats){ const a=wr(...Object.values(patWR(s1,pat))), b=wr(...Object.values(patWR(s2,pat)));
      if(a.N<300||b.N<300) continue; const same=Math.sign(a.wr-50)===Math.sign(b.wr-50); if(!same)continue;
      const score=Math.min(Math.abs(a.wr-50),Math.abs(b.wr-50)); if(!best||score>best.score) best={pat,a,b,score};
    }
    if(!best){ console.log(`${ASSETS[id].padEnd(8)} | (no consistent pattern w/ >=300 trades)`); continue; }
    const mode=best.a.wr>50?'UP':'DOWN'; const eff1=Math.max(best.a.wr,100-best.a.wr),eff2=Math.max(best.b.wr,100-best.b.wr);
    const hit=eff1-best.a.ci>53.5&&eff2-best.b.ci>53.5;
    console.log(`${ASSETS[id].padEnd(8)} | ${best.pat.map(psym).join('-').padEnd(13)} | ${(best.a.wr.toFixed(1)+'% ('+best.a.N+')').padEnd(16)} | ${(best.b.wr.toFixed(1)+'% ('+best.b.N+')').padEnd(16)} | ${mode.padEnd(5)} | ${hit?'✅':''}`);
  }
  console.log(`\n(streak: >50=momentum, <50=reversion; pattern mode = next tends UP/DOWN · ✅ = clears BE both windows)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
