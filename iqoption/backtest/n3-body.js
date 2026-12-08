// n=3 body recompute (drift-free): n3 = loggedN1 × 2·prior1Body / (prior1Body+prior2Body). Match candle by logged MA20.
const { chromium } = require('playwright-core');
const N=20;
const T = [
  {res:'LOSS', id:2045, name:'FR40',    dir:'LOWER',  ma20:8187.791, n1:0.60},
  {res:'LOSS', id:2188, name:'USD/DOP', dir:'HIGHER', ma20:58.301,   n1:0.66},
  {res:'LOSS', id:2045, name:'FR40',    dir:'HIGHER', ma20:8199.593, n1:0.64},
  {res:'LOSS', id:2432, name:'USD/MYR', dir:'LOWER',  ma20:4.199,    n1:0.22},
  {res:'WIN ', id:2188, name:'USD/DOP', dir:'LOWER',  ma20:58.299,   n1:0.22},
  {res:'WIN ', id:2299, name:'USD/COP', dir:'LOWER',  ma20:3478.615, n1:0.50},
  {res:'WIN ', id:2432, name:'USD/MYR', dir:'LOWER',  ma20:4.196,    n1:1.48},
  {res:'WIN ', id:79,   name:'EUR/JPY', dir:'LOWER',  ma20:182.731,  n1:0.17},
  {res:'WIN ', id:77,   name:'EUR/GBP', dir:'LOWER',  ma20:0.874,    n1:0.13},
  {res:'WIN ', id:1857, name:'XAUUSD',  dir:'HIGHER', ma20:4112.563, n1:0.07},
];
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__b){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__bsock=this;}catch(e){}return O.call(this,d);};window.__b=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__bsock&&window.__bsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(T.map(t=>t.id))]; let rn=0;
  for(const id of ids){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o=>{const s=window.__bsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to:Math.floor(Date.now()/1000),count:400,only_closed:true}}});
    await new Promise(r=>setTimeout(r,150)); }
  await new Promise(r=>setTimeout(r,6000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  console.log('\n=== n=1 (logged) vs n=3 (3-candle avg) body · today\'s trades ===\n');
  console.log('  res   asset    dir     n1 body   n3 body   Δ');
  const wN3=[], lN3=[], wN1=[], lN1=[];
  for(const tr of T){const M=got[tr.id]; if(!M){console.log('  '+tr.name+' no candles'); continue;}
    let bt=null,be=1e9; for(const[t]of M){const s=stats(M,t);if(!s)continue;const e=Math.abs(s.mean-tr.ma20);if(e<be){be=e;bt=t;}}
    const p1=M.get(bt-60), p2=M.get(bt-120);
    if(!p1||!p2){console.log('  '+tr.name+' missing prior'); continue;}
    const b1=Math.abs(p1.c-p1.o), b2=Math.abs(p2.c-p2.o);
    const n3 = (b1+b2)>0 ? tr.n1 * (2*b1)/(b1+b2) : tr.n1;
    const d = n3 - tr.n1;
    (tr.res.trim()==='WIN'?wN3:lN3).push(n3); (tr.res.trim()==='WIN'?wN1:lN1).push(tr.n1);
    const ico=tr.res.trim()==='WIN'?'🟢':'🔴';
    console.log('  '+ico+' '+tr.name.padEnd(8)+' '+tr.dir.padEnd(6)+' '+tr.n1.toFixed(2)+'x      '+n3.toFixed(2)+'x     '+(d>=0?'+':'')+d.toFixed(2));
  }
  const avg=a=>a.length?(a.reduce((x,y)=>x+y,0)/a.length).toFixed(2):'-';
  console.log('\n  averages:   n1            n3');
  console.log('  WINS   ('+wN3.length+'):   '+avg(wN1)+'x         '+avg(wN3)+'x');
  console.log('  LOSSES ('+lN3.length+'):   '+avg(lN1)+'x         '+avg(lN3)+'x');
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
