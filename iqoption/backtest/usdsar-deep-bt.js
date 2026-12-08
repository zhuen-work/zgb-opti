// USD/SAR deep-dive: the OTC mine flagged it as a consistent mean-REVERTER. Confirm across 5 non-overlapping
// windows (offsets 0/7/14/21/28d) — fade a streak of >=k same-dir candles (bet reversal). Per-window + pooled WR.
// "Best of 10 assets" can be a multiple-comparison artifact; 5 independent windows + pooled CI is the real test.
const { chromium } = require('playwright-core');
const SAR=2431; const BLOCKS=Number(process.env.BLOCKS||18); const OFFSETS=[0,7,14,21,28];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ if(reqMap[p.request_id]!==SAR)return; for(const c of p.msg.candles) if(c.to-c.from===60) cur.set(c.from,c.close); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const m=new Map(); cur=m; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; const rid='us'+(++rn); reqMap[rid]=SAR;
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:SAR, size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,150)); } await new Promise(r=>setTimeout(r,4000)); return m; }
  const wins=[]; for(const off of OFFSETS){ console.log(`fetching offset ${off}d...`); wins.push(await grab(off)); }

  const series=m=>{ const arr=[...m.entries()].sort((a,b)=>a[0]-b[0]); const out=[]; for(let i=1;i<arr.length;i++){ if(arr[i][0]-arr[i-1][0]!==60)continue; const d=arr[i][1]>arr[i-1][1]?1:(arr[i][1]<arr[i-1][1]?-1:0); out.push(d); } return out; };
  // FADE rule: after >=k consecutive same-dir, bet REVERSAL on next. returns reversal W/L.
  function fade(s,k){ let W=0,L=0; for(let i=k-1;i<s.length-1;i++){ if(s[i]===0)continue; let run=true; for(let j=0;j<k;j++){ if(s[i-j]!==s[i]){run=false;break;} } if(!run)continue; const nx=s[i+1]; if(nx===0)continue; if(nx===-s[i])W++;else L++; } return {W,L}; }
  const wr=(W,L)=>{ const N=W+L; return {N,wr:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
  const S=wins.map(series);
  console.log(`\n=== USD/SAR FADE-STREAK (bet reversal after k same-dir candles) · 5 windows · breakeven 53.5% ===\n`);
  for(const k of [2,3,4,5]){
    let PW=0,PL=0; const cells=[];
    for(const s of S){ const r=fade(s,k); PW+=r.W; PL+=r.L; const x=wr(r.W,r.L); cells.push(`${x.wr.toFixed(1)}%(${x.N})`); }
    const p=wr(PW,PL);
    console.log(`fade k>=${k} | ${cells.map(c=>c.padEnd(13)).join(' ')} | POOLED ${p.wr.toFixed(1)}% ±${p.ci.toFixed(1)} (${p.N}) ${p.wr-p.ci>53.5?'✅ CLEARS BE':(p.wr>53.5?'>BE (CI grazes)':'<BE')}`);
  }
  console.log(`\n(each cell = reversal WR for one window; pooled across all 5 · ✅ only if pooled CI lower bound > 53.5%)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
