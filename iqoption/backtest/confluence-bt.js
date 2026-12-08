// CONFLUENCE test — can stacking independent weak signals on the SAME trade clear the bar?
// USD/SAR (mean-reverter): vote each candle from (B) 1-bar reversion, (S) 3-streak reversion, (V) cross-asset
//   USD/VND fade. Trade only when the chosen votes AGREE. BTC: (LL) AUS200->BTC lead-lag follow + (R) BTC 1-bar reversion.
// Outcome close[f]->close[f+60]. Two windows; a real combined edge must clear ~53.5% in BOTH (single signals ~51%).
const { chromium } = require('playwright-core');
const SAR=2431, VND=2434, BTC=2270, AUS=2048;
const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7);
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
const sgn=x=>x>0?1:(x<0?-1:0);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={}; const NEED=[SAR,VND,BTC,AUS];
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cur[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cur[id].set(c.from,c.close); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of NEED) c[id]=new Map(); cur=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of NEED){ const rid='cf'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:id, size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,150)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);

  // build USD/SAR decision rows with votes
  function sarRows(win){ const s=win[SAR], v=win[VND]; const rows=[];
    for(const [f,c] of s){ const c1=s.get(f-60),c2=s.get(f-120),c3=s.get(f-180),nx=s.get(f+60), vf=v.get(f),v1=v.get(f-60);
      if([c1,c2,c3,nx,vf,v1].some(x=>x===undefined))continue; if(nx===c)continue;
      const dLast=sgn(c-c1), d2=sgn(c1-c2), d3=sgn(c2-c3); const up=nx>c;
      const B=-dLast;                                   // 1-bar fade
      const S=(dLast!==0&&dLast===d2&&d2===d3)? -dLast : 0;  // 3-streak fade (else abstain)
      const V=-sgn(vf-v1);                              // fade USD/VND last move
      rows.push({B,S,V,up});
    } return rows;
  }
  // BTC rows: LL = follow AUS200 last move; R = BTC 1-bar reversion
  function btcRows(win){ const s=win[BTC], a=win[AUS]; const rows=[];
    for(const [f,c] of s){ const c1=s.get(f-60),nx=s.get(f+60), af=a.get(f),a1=a.get(f-60);
      if([c1,nx,af,a1].some(x=>x===undefined))continue; if(nx===c)continue;
      const LL=sgn(af-a1); const R=-sgn(c-c1); const up=nx>c;
      rows.push({LL,R,up});
    } return rows;
  }
  const evalRule=(rows, pick)=>{ let W=0,L=0; for(const r of rows){ const v=pick(r); if(v===0)continue; const won=(v>0)===r.up; if(won)W++;else L++; } return wr(W,L); };
  // confluence pick: all listed votes must be non-zero AND agree; returns agreed dir or 0
  const agree=(...keys)=>(r)=>{ const vs=keys.map(k=>r[k]); if(vs.some(x=>x===0))return 0; return vs.every(x=>x===vs[0])?vs[0]:0; };

  const R1=sarRows(W1), R2=sarRows(W2), Bt1=btcRows(W1), Bt2=btcRows(W2);
  const line=(name,a,b)=>{ const same=Math.sign(a.pct-50)===Math.sign(b.pct-50); const e1=Math.max(a.pct,100-a.pct),e2=Math.max(b.pct,100-b.pct); const clears=same&&a.N&&b.N&&e1-a.ci>53.5&&e2-b.ci>53.5;
    console.log(`${name.padEnd(28)} | ${(a.N?a.pct.toFixed(1)+'% ('+a.N+')':'n/a').padEnd(17)} | ${(b.N?b.pct.toFixed(1)+'% ('+b.N+')':'n/a').padEnd(17)} | ${clears?'✅ CLEARS':''}`); };
  console.log(`\n=== CONFLUENCE · W1 now / W2 ${OOS_OFFSET}d · breakeven 53.5% ===\n`);
  console.log('USD/SAR rule                 | W1 win rate (n)   | W2 win rate (n)   | clears?');
  console.log('-----------------------------|-------------------|-------------------|--------');
  line('B  1-bar reversion',        evalRule(R1,r=>r.B),   evalRule(R2,r=>r.B));
  line('S  3-streak reversion',     evalRule(R1,r=>r.S),   evalRule(R2,r=>r.S));
  line('V  USD/VND cross-fade',     evalRule(R1,r=>r.V),   evalRule(R2,r=>r.V));
  line('B & V agree',               evalRule(R1,agree('B','V')), evalRule(R2,agree('B','V')));
  line('S & V agree',               evalRule(R1,agree('S','V')), evalRule(R2,agree('S','V')));
  line('B & S & V agree',           evalRule(R1,agree('B','S','V')), evalRule(R2,agree('B','S','V')));
  console.log('\nBTC/USD rule                 | W1 win rate (n)   | W2 win rate (n)   | clears?');
  console.log('-----------------------------|-------------------|-------------------|--------');
  line('LL  AUS200->BTC lead-lag',  evalRule(Bt1,r=>r.LL), evalRule(Bt2,r=>r.LL));
  line('R   BTC 1-bar reversion',   evalRule(Bt1,r=>r.R),  evalRule(Bt2,r=>r.R));
  line('LL & R agree',              evalRule(Bt1,agree('LL','R')), evalRule(Bt2,agree('LL','R')));
  console.log(`\n(✅ = combined win rate clears 53.5% in BOTH windows after CI; single signals ~51%)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
