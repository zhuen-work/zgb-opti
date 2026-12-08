// Recompute body ratio (+confirm K) for the recent session's 5 losses. Match signal candle by logged MA20.
const { chromium } = require('playwright-core');
const L = [
  {id:77,  name:'EUR/GBP', dir:'HIGHER', close:0.876,    ma20:0.876,    K:'1.81'},
  {id:2299,name:'USD/COP', dir:'HIGHER', close:3422.335, ma20:3400.885, K:'1.80'},
  {id:2048,name:'AUS200',  dir:'LOWER',  close:8869.229, ma20:8876.288, K:'2.15'},
  {id:84,  name:'GBP/JPY', dir:'HIGHER', close:219.508,  ma20:219.306,  K:'1.98'},
  {id:2048,name:'AUS200',  dir:'HIGHER', close:8887.778, ma20:8876.547, K:'2.43'},
];
const N=20;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__b){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__bsock=this;}catch(e){}return O.call(this,d);};window.__b=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__bsock&&window.__bsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(L.map(x=>x.id))]; let rn=0;
  for(const id of ids){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
    await page.evaluate(o=>{const s=window.__bsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to:Math.floor(Date.now()/1000),count:400,only_closed:true}}});
    await new Promise(r=>setTimeout(r,150)); }
  await new Promise(r=>setTimeout(r,6000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  console.log('\n=== recent 5 losses · K (logged) + body ratio (recomputed, ~approx) ===\n');
  console.log('  asset     dir     K(log)   body ratio   fitΔ');
  for(const tr of L){ const M=got[tr.id]; if(!M){console.log('  '+tr.name+' no candles');continue;}
    let bt=null,be=1e9; for(const[t]of M){const s=stats(M,t);if(!s)continue;const e=Math.abs(s.mean-tr.ma20);if(e<be){be=e;bt=t;}}
    const sig=M.get(bt),prev=M.get(bt-60);
    const b1=Math.abs(sig.c-sig.o),b2=prev?Math.abs(prev.c-prev.o):0; const ratio=b2>0?b1/b2:99;
    console.log('  '+tr.name.padEnd(8)+' '+tr.dir.padEnd(6)+' '+tr.K+'σ    '+ratio.toFixed(2)+'x        '+be.toFixed(4));
  }
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
