// FRACTAL BREAKOUT + candle-colour combo filter. Base = close-break of a Bill Williams 5-bar fractal
// (up-fractal break -> HIGHER, down -> LOWER). Then filter by the breakout candle's colour pattern:
//  mom1/fade1 (1-candle), and 4 two-candle (prev,sig) combos. Combos defined FOR HIGHER, mirrored for LOWER.
// Entry close[j] -> settle close[j+1]. Two windows. breakeven 53.5%, win rates in %.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1971:'US500', 1978:'SOL/USD', 2048:'AUS200', 2270:'BTC/USD', 2431:'USD/SAR', 2432:'USD/MYR', 2434:'USD/VND', 2435:'USD/NGN', 2436:'USD/PHP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), OOS_OFFSET=Number(process.env.OOS_OFFSET||7);
const wr=(W,L)=>{ const N=W+L; return {N,pct:N?W/N*100:0,ci:N?1.96*Math.sqrt(0.25/N)*100:0}; };
const swap=c=>c==='G'?'R':(c==='R'?'G':'-');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ const id=reqMap[p.request_id]; if(!id||!cur[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cur[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close}); } });
  await page.evaluate(() => { if(!window.__btHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__btsock=this; }catch(e){} return O.call(this,d);}; window.__btHooked=true; } }).catch(()=>{});
  for(let i=0;i<30;i++){ const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000)); }
  let rn=0;
  async function grab(off){ const c={}; for(const id of IDS) c[id]=new Map(); cur=c; const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){ const toK=baseTo-k*36000; for(const id of IDS){ const rid='fc'+id+'-'+(++rn); reqMap[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__btsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toK, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,160)); } } await new Promise(r=>setTimeout(r,6000)); return c; }
  console.log('fetching window 1...'); const W1=await grab(0);
  console.log(`fetching window 2 (${OOS_OFFSET}d)...`); const W2=await grab(OOS_OFFSET);

  function signals(win){ const out=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]}));
      const col=arr.map(c=> c.c>c.o?'G':(c.c<c.o?'R':'-'));
      let upLvl=null,upAct=false,dnLvl=null,dnAct=false;
      for(let j=4;j<arr.length-1;j++){
        const c=j-2;
        if(c>=2){ const H=arr,L=arr;
          if(H[c].h>H[c-1].h&&H[c].h>H[c-2].h&&H[c].h>H[c+1].h&&H[c].h>H[c+2].h){ upLvl=H[c].h; upAct=true; }
          if(L[c].l<L[c-1].l&&L[c].l<L[c-2].l&&L[c].l<L[c+1].l&&L[c].l<L[c+2].l){ dnLvl=L[c].l; dnAct=true; }
        }
        if(arr[j+1].from-arr[j].from!==60) continue;
        const e=arr[j].c, n=arr[j+1].c; if(n===e) continue;
        let dir=null;
        if(upAct&&arr[j].c>upLvl){ dir='HIGHER'; upAct=false; }
        else if(dnAct&&arr[j].c<dnLvl){ dir='LOWER'; dnAct=false; }
        if(!dir) continue;
        const won = dir==='HIGHER' ? n>e : n<e;
        out.push({dir, prev:col[j-1], sig:col[j], won});
      }
    }
    return out;
  }
  const S1=signals(W1), S2=signals(W2);
  // filters: predicate on a signal. combos defined for HIGHER, mirrored for LOWER.
  const combo=(pH,sH)=>(s)=>{ const p=s.dir==='HIGHER'?pH:swap(pH), q=s.dir==='HIGHER'?sH:swap(sH); return s.prev===p&&s.sig===q; };
  const FILTERS=[
    ['all (no filter)', ()=>true],
    ['mom1  sig=trend (G/​R)', s=> s.sig===(s.dir==='HIGHER'?'G':'R')],
    ['fade1 sig=opp', s=> s.sig===(s.dir==='HIGHER'?'R':'G')],
    ['GG  prev+sig trend (mom)', combo('G','G')],
    ['RG  fade then confirm', combo('R','G')],
    ['GR  trend then fade', combo('G','R')],
    ['RR  two opp', combo('R','R')],
  ];
  console.log(`\n=== FRACTAL BREAKOUT + CANDLE COMBO · W1 now / W2 ${OOS_OFFSET}d · breakeven 53.5% ===\n`);
  console.log('filter                     | W1 win rate (n)   | W2 win rate (n)   | clears BE?');
  console.log('---------------------------|-------------------|-------------------|----------');
  for(const [name,f] of FILTERS){ let w1=0,l1=0,w2=0,l2=0;
    for(const s of S1){ if(!f(s))continue; if(s.won)w1++;else l1++; }
    for(const s of S2){ if(!f(s))continue; if(s.won)w2++;else l2++; }
    const a=wr(w1,l1), b=wr(w2,l2); const same=Math.sign(a.pct-50)===Math.sign(b.pct-50);
    const e1=Math.max(a.pct,100-a.pct),e2=Math.max(b.pct,100-b.pct); const clears=same&&a.N&&b.N&&e1-a.ci>53.5&&e2-b.ci>53.5;
    console.log(`${name.padEnd(26)} | ${(a.N?a.pct.toFixed(1)+'% ('+a.N+')':'n/a').padEnd(17)} | ${(b.N?b.pct.toFixed(1)+'% ('+b.N+')':'n/a').padEnd(17)} | ${clears?'✅ YES':''}`);
  }
  console.log(`\n(win rate vs 53.5% breakeven · ✅ = clears it in BOTH windows after CI)`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
