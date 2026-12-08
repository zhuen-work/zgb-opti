const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const ASSETS = { 1971:'US500', 2434:'USD/VND', 2186:'USD/ARS', 2188:'USD/DOP' };
const RANGES = [[5000,12000,1971],[15000,40000,2434],[800,3000,2186],[30,120,2188]];
const assetByValue = v => { for (const [lo,hi,id] of RANGES) if (v>=lo&&v<=hi) return id; return null; };
const BE = 52.9;
const sma = (a,n,i) => { if (i+1<n) return null; let s=0; for (let k=i-n+1;k<=i;k++) s+=a[k]; return s/n; };
const MASETS = [[10,20,60],[5,10,20],[3,10,30],[5,20,50],[10,30,60],[8,21,55]];

function dirAt(cl,arr,i,f,m,s){
  const mf=sma(cl,f,i), mm=sma(cl,m,i), ms=sma(cl,s,i); if(ms==null) return null;
  const c=arr[i].c, hi=arr[i].h, lo=arr[i].l;
  if(mf<mm&&mm<ms&&c<mf&&hi>=mf) return 'LOWER';
  if(mf>mm&&mm>ms&&c>mf&&lo<=mf) return 'HIGHER';
  return null;
}
function evalRange(arr, set, invert, filt, i0, i1){
  const cl=arr.map(x=>x.c); const [f,m,s]=set; let W=0,L=0,T=0;
  const start=Math.max(s,i0), end=Math.min(arr.length-1,i1);
  for(let i=start;i<end;i++){
    let dir=dirAt(cl,arr,i,f,m,s); if(!dir) continue;
    if(filt && !filt({arr,cl,i,f,m,s})) continue;
    if(invert) dir=dir==='HIGHER'?'LOWER':'HIGHER';
    const nx=arr[i+1].c, c=arr[i].c;
    if(nx===c) T++; else if((dir==='HIGHER')===(nx>c)) W++; else L++;
  }
  return {W,L,T};
}
const wr = r => (r.W+r.L)?r.W/(r.W+r.L)*100:0;
const add = (a,b)=>({W:a.W+b.W,L:a.L+b.L,T:a.T+b.T});

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const cand = {}; for (const id in ASSETS) cand[id]=new Map();
  page.on('websocket', ws => ws.on('framereceived', f => {
    if (typeof f.payload!=='string') return; let p; try{p=JSON.parse(f.payload);}catch{return;}
    if (p.name==='candles' && p.msg && Array.isArray(p.msg.candles)){
      const cs=p.msg.candles.filter(c=>c.to-c.from===60); if(!cs.length) return;
      const id=assetByValue(cs[Math.floor(cs.length/2)].close); if(!id||!cand[id]) return;
      for(const c of cs) cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});
    }
    if (p.name==='candle-generated' && p.msg && p.msg.size===60){ const m=p.msg; if(cand[m.active_id]) cand[m.active_id].set(m.from,{o:m.open,h:m.max,l:m.min,c:m.close}); }
  }));
  console.log('capturing history...');
  await page.reload({ waitUntil:'domcontentloaded', timeout:60000 }).catch(e=>console.log('reload warn '+e.message));
  await sleep(20000);

  const pool=[];
  for (const id in ASSETS){ const arr=[...cand[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length>=80) pool.push({id,arr}); }
  console.log('assets:', pool.map(p=>ASSETS[p.id]+'='+p.arr.length).join(' '));

  const fExt = ({arr,cl,i,s}) => { const ms=sma(cl,s,i); return Math.abs(arr[i].c-ms)/arr[i].c <= 0.0015; };
  const variants=[];
  for (const set of MASETS) for (const inv of [false,true]) for (const [fn,fname] of [[null,''],[fExt,'+ext']]) {
    // full + train(70%) + test(30%)
    let full={W:0,L:0,T:0}, tr={W:0,L:0,T:0}, te={W:0,L:0,T:0};
    for (const {arr} of pool){
      const cut=Math.floor(arr.length*0.7);
      full=add(full, evalRange(arr,set,inv,fn,0,Infinity));
      tr  =add(tr,   evalRange(arr,set,inv,fn,0,cut));
      te  =add(te,   evalRange(arr,set,inv,fn,cut,Infinity));
    }
    variants.push({ name:`${set.join('/')}${inv?' fade':'    '}${fname}`, full, tr, te });
  }
  variants.sort((a,b)=> wr(b.te)-wr(a.te));
  console.log(`\n=== SWEEP (sorted by OOS test winrate; breakeven ${BE}%) ===`);
  console.log('variant'.padEnd(22)+'  full(n)        train          test(OOS)');
  for (const v of variants){
    const f=`${wr(v.full).toFixed(1)}%(${v.full.W+v.full.L})`;
    const t=`${wr(v.tr).toFixed(1)}%(${v.tr.W+v.tr.L})`;
    const e=`${wr(v.te).toFixed(1)}%(${v.te.W+v.te.L})`;
    const flag = (wr(v.full)>=BE && wr(v.tr)>=BE && wr(v.te)>=BE && (v.te.W+v.te.L)>=25) ? '  <== robust' : '';
    console.log(v.name.padEnd(22)+'  '+f.padEnd(15)+t.padEnd(15)+e+flag);
  }
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
