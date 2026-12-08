const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const ASSETS = { 1971:'US500', 2434:'USD/VND', 2186:'USD/ARS', 2188:'USD/DOP' };
const RANGES = [[5000,12000,1971],[15000,40000,2434],[800,3000,2186],[30,120,2188]];
const assetByValue = v => { for (const [lo,hi,id] of RANGES) if (v>=lo&&v<=hi) return id; return null; };
const BE = 52.9;  // breakeven win-rate % at ~89% payout

const sma = (a,n,i) => { if (i+1<n) return null; let s=0; for (let k=i-n+1;k<=i;k++) s+=a[k]; return s/n; };

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const cand = {}; for (const id in ASSETS) cand[id] = new Map();   // from -> {o,h,l,c}
  page.on('websocket', ws => ws.on('framereceived', f => {
    if (typeof f.payload !== 'string') return; let p; try { p = JSON.parse(f.payload); } catch { return; }
    if (p.name==='candles' && p.msg && Array.isArray(p.msg.candles)) {
      const cs = p.msg.candles.filter(c=>c.to-c.from===60); if (!cs.length) return;
      const id = assetByValue(cs[Math.floor(cs.length/2)].close); if (!id||!cand[id]) return;
      for (const c of cs) cand[id].set(c.from, {o:c.open,h:c.max,l:c.min,c:c.close});
    }
    if (p.name==='candle-generated' && p.msg && p.msg.size===60) {
      const m=p.msg; if (cand[m.active_id]) cand[m.active_id].set(m.from, {o:m.open,h:m.max,l:m.min,c:m.close});
    }
  }));
  console.log('reloading to capture candle history (read-only, no trading)...');
  await page.reload({ waitUntil:'domcontentloaded', timeout:60000 }).catch(e=>console.log('reload warn '+e.message));
  await sleep(20000);

  // replay rule with optional extra filter; outcome = next close vs this close
  function run(arr, filt, invert) {
    const cl = arr.map(x=>x.c); let W=0,L=0,T=0;
    for (let i=60; i<arr.length-1; i++) {
      const m10=sma(cl,10,i), m20=sma(cl,20,i), m60=sma(cl,60,i);
      if (m60==null) continue;
      const c=arr[i].c, hi=arr[i].h, lo=arr[i].l;
      let dir=null;
      if (m10<m20 && m20<m60 && c<m10 && hi>=m10) dir='LOWER';
      else if (m10>m20 && m20>m60 && c>m10 && lo<=m10) dir='HIGHER';
      if (!dir) continue;
      if (filt && !filt({i,arr,cl,m10,m20,m60,c,hi,lo,dir})) continue;
      if (invert) dir = dir==='HIGHER'?'LOWER':'HIGHER';
      const nx=arr[i+1].c;
      if (nx===c) T++; else if ((dir==='HIGHER')===(nx>c)) W++; else L++;
    }
    return {W,L,T};
  }

  // filters
  const fSep   = th => ({m10,m60,c}) => Math.abs(m10-m60)/c >= th;                 // MA10-MA60 fan
  const fSlope = ({i,cl,dir}) => { const p=sma(cl,10,i-1), m=sma(cl,10,i); return p!=null && (dir==='HIGHER'? m>p : m<p); };
  const fExt   = th => ({c,m60}) => Math.abs(c-m60)/c <= th;                        // not over-extended
  const fBody  = k => ({c,m10,arr,i}) => { const rng=(arr[i].h-arr[i].l)||1e-9; return Math.abs(c-m10)/rng >= k; }; // decisive reject

  const pool = [];
  const hist = [];
  for (const id in ASSETS) {
    const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]);
    hist.push(`${ASSETS[id]}=${arr.length}`);
    if (arr.length>=80) pool.push({id,arr});
  }
  console.log('HISTORY: '+hist.join(' '));

  function show(name, fn, invert) {
    let W=0,L=0,T=0;
    for (const {arr} of pool){ const r=run(arr,fn,invert); W+=r.W; L+=r.L; T+=r.T; }
    const n=W+L, wr=n?W/n*100:0;
    console.log(`${name.padEnd(32)} n=${String(n).padStart(4)}  W=${W} L=${L}  winrate=${wr.toFixed(1)}%  ${n?(wr>=BE?'>= BE':'< BE'):''}`);
  }

  console.log(`\n=== POOLED (breakeven ${BE}%) ===`);
  show('baseline (current rule)', null, false);
  show('baseline INVERTED (fade)', null, true);
  show('+ MA-sep >= 0.0003', fSep(0.0003), false);
  show('+ MA-sep >= 0.0006', fSep(0.0006), false);
  show('+ MA-sep >= 0.0010', fSep(0.0010), false);
  show('+ MA10 slope', fSlope, false);
  show('+ not-extended <=0.0015', fExt(0.0015), false);
  show('+ decisive body >=0.3R', fBody(0.3), false);
  show('+ sep0.0006 & slope', c=>fSep(0.0006)(c)&&fSlope(c), false);
  show('+ sep0.0006 & slope & body0.3', c=>fSep(0.0006)(c)&&fSlope(c)&&fBody(0.3)(c), false);

  console.log('\n=== PER-ASSET baseline ===');
  for (const {id,arr} of pool){ const r=run(arr,null,false); const n=r.W+r.L, wr=n?r.W/n*100:0; console.log(`${ASSETS[id].padEnd(10)} candles=${arr.length} n=${n} winrate=${wr.toFixed(1)}%`); }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
