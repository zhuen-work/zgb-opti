// Read-only signal + feed-health monitor. NO balance, NO trades, NO account dependency.
// Use to compare signal frequency / feed freshness across accounts (demo vs live) or chart layouts.
const { chromium } = require('playwright-core');
const fs = require('fs');
const LOG = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\monitor-signals.log';
const ASSETS = { 76:'EUR/USD', 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2186:'USD/ARS', 2188:'USD/DOP', 2270:'BTC/USD', 2431:'USD/SAR', 2434:'USD/VND' };
const PAYOUT = { 1971:0.90, 2270:0.90, 76:0.88, 2431:0.88 };  // default 0.89
const RANGES = [[0.5,2,76],[2,10,2431],[40,70,2188],[70,200,1978],[800,3000,2186],[3000,6000,1857],[6000,12000,1971],[15000,40000,2434],[50000,120000,2270]];
const assetByValue = v => { for (const [lo,hi,id] of RANGES) if (v>=lo&&v<=hi) return id; return null; };
const sma = (a,n) => a.length<n ? null : a.slice(-n).reduce((x,y)=>x+y,0)/n;
const ema = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
// Elder Impulse System (12,26,9,13): same as autotrader.js
const elderColor = (closes) => {
  if (closes.length < 28) return null;
  const e12 = ema(closes, 12), e26 = ema(closes, 26);
  const macd = closes.map((_, i) => e12[i] - e26[i]);
  const sig = ema(macd, 9);
  const hist = macd.map((v, i) => v - sig[i]);
  const e13 = ema(closes, 13);
  const i = closes.length - 1;
  if (i < 1) return 'WHITE';
  const histUp = hist[i] > hist[i-1];
  const emaUp = e13[i] > e13[i-1];
  if (histUp && emaUp) return 'GREEN';
  if (!histUp && !emaUp) return 'RED';
  return 'WHITE';
};
const instrumentExpirySec = price => { const sym = price && price.prices && price.prices[0] && price.prices[0].call && price.prices[0].call.symbol; if (!sym) return 0; const m = sym.match(/A(\d{8})D(\d{6})T1M/); if (!m) return 0; const d=m[1], t=m[2]; return Date.UTC(+d.slice(0,4),+d.slice(4,6)-1,+d.slice(6,8),+t.slice(0,2),+t.slice(2,4),+t.slice(4,6))/1000; };
const log = l => { console.log(l); try{fs.appendFileSync(LOG, new Date().toISOString()+' '+l+'\n');}catch(_){} };

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c=>c.pages()).find(p=>/traderoom/i.test(p.url()));
  if (!page) { log('no traderoom'); process.exit(1); }
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  await page.evaluate(() => { if(!window.__iqHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__iqsock=this; }catch(e){} return O.call(this,d); }; window.__iqHooked=true; } });

  const st = {}; for (const id in ASSETS) st[id] = { closesByFrom:new Map(), cur:null, price:null, candleCount:0, priceCount:0, signals:0 };
  let serverMs=null; let evaluatedFor=null;

  client.on('Network.webSocketFrameReceived', e => {
    const pl=e.response&&e.response.payloadData; if(typeof pl!=='string') return; let p; try{p=JSON.parse(pl);}catch{return;}
    const n = p.name;
    if (n==='timeSync') { serverMs=p.msg; tick(); return; }
    if (n==='candles' && p.msg && Array.isArray(p.msg.candles)) {
      const cs=p.msg.candles.filter(c=>c.to-c.from===60); if(!cs.length) return;
      const id = assetByValue(cs[Math.floor(cs.length/2)].close);
      if (id && st[id]) for (const c of cs) if (!st[id].closesByFrom.has(c.from)) st[id].closesByFrom.set(c.from, c.close);
    }
    if (n==='candle-generated' && p.msg && p.msg.size===60) {
      const m=p.msg, id=m.active_id, s=st[id]; if (!s) return;
      s.candleCount++;
      if (s.cur && m.from!==s.cur.from && !s.closesByFrom.has(s.cur.from)) s.closesByFrom.set(s.cur.from, s.cur.close);
      s.cur = { from:m.from, to:m.to, open:m.open, close:m.close, min:m.min, max:m.max };
    }
    if (n==='digital-option-client-price-generated' && p.msg && st[p.msg.asset_id]) { st[p.msg.asset_id].price = p.msg; st[p.msg.asset_id].priceCount++; }
  });

  // seed candles per asset
  for (const id of Object.keys(ASSETS)) {
    const toSec=Math.floor((serverMs||Date.now())/1000);
    await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'seed'+id, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toSec, count:600, only_closed:true } } });
    await new Promise(r=>setTimeout(r,250));
  }

  // Mirror of autotrader.js evalAsset: Elder Impulse transition + MA5/20/60 stack.
  function evalAsset(s) {
    const arr = [...s.closesByFrom.entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]);
    if (arr.length < 60 || !s.cur) return null;
    const m5 = sma(arr, 5), m20 = sma(arr, 20), m60 = sma(arr, 60);
    if (m5 == null || m20 == null || m60 == null) return null;
    const c = s.cur.close;
    const elderLast = elderColor(arr);
    const elderPrev = elderColor(arr.slice(0, -1));
    if (!elderLast || !elderPrev) return null;
    if (c > m5 && c > m20 && c > m60 && elderPrev === 'GREEN' && elderLast === 'WHITE') return 'HIGHER';
    if (c < m5 && c < m20 && c < m60 && elderPrev === 'RED'   && elderLast === 'WHITE') return 'LOWER';
    return null;
  }

  function tick() {
    if (serverMs==null) return;
    const nowSec=serverMs/1000, close=Math.ceil(nowSec/60)*60;
    if (close-nowSec>3 || evaluatedFor===close) return;
    evaluatedFor=close;
    for (const id in st) {
      const s=st[id]; const dir=evalAsset(s); if (!dir) continue;
      const exp=instrumentExpirySec(s.price); const ttl=exp?(exp-nowSec).toFixed(0):'n/a';
      s.signals++;
      log(`SIGNAL ${ASSETS[id]} ${dir} expTTL=${ttl}s candles=${s.candleCount} prices=${s.priceCount}`);
    }
  }

  // periodic feed-health snapshot
  setInterval(() => {
    if (!serverMs) return;
    const lines = Object.keys(ASSETS).map(id => { const s=st[id]; const exp=instrumentExpirySec(s.price); const ttl=exp?(exp-serverMs/1000).toFixed(0):'?'; return `${ASSETS[id]}: c=${s.candleCount} p=${s.priceCount} sig=${s.signals} ttl=${ttl}s`; });
    log('[health] ' + lines.join(' | '));
  }, 60000);

  log(`monitor-signals UP (Elder Impulse rule, MA5/20/60) — read-only, no trades`);
})().catch(e=>{ try{fs.appendFileSync(LOG,'ERROR '+e.message+'\n');}catch(_){}; process.exit(1); });
