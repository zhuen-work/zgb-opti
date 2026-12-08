const { chromium } = require('playwright-core');
const ID = 2186, N = 20, K = 3;
const U = (h,m)=>Date.UTC(2026,5,20,h,m,0)/1000;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages = b.contexts().flatMap(c=>c.pages()); const page = pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const M = new Map(); const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl)}catch{return} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ if(reqMap[p.request_id]!==ID)return; for(const c of p.msg.candles) if(c.to-c.from===60) M.set(c.from,{c:c.close,lo:c.min,hi:c.max}); } });
  await page.evaluate(()=>{if(!window.__h){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__s=this}catch(e){}return O.call(this,d)};window.__h=1}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__s&&window.__s.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  for(let blk=0;blk<3;blk++){const rid='r'+blk;reqMap[rid]=ID;await page.evaluate(o=>{const s=window.__s;if(s&&s.readyState===1)s.send(JSON.stringify(o))},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:ID,size:60,to:Math.floor(Date.now()/1000)-blk*36000,count:600,only_closed:true}}});await new Promise(r=>setTimeout(r,300));}
  await new Promise(r=>setTimeout(r,3000));
  const lband = t => { const cl=[]; for(let k=0;k<N;k++){const cd=M.get(t-k*60); if(!cd)return null; cl.push(cd.c);} const mean=cl.reduce((a,b)=>a+b,0)/N; let v=0; for(const x of cl)v+=(x-mean)**2; return mean - K*Math.sqrt(v/N); };
  console.log(`USD/ARS · BB(20, dev 3) lower band vs candle close & wick-low:\n`);
  console.log(`  candle   close       low(wick)   3σ-lowerband   close<band?  low<band?`);
  for (const [h,m] of [[11,7],[11,8],[11,9],[11,10],[11,11]]) {
    const t=U(h,m); const cd=M.get(t); const lb=lband(t); if(!cd||lb==null){console.log(`  ${h}:${m} missing`);continue;}
    console.log(`  ${String(h)+':'+String(m).padStart(2,'0')}    ${cd.c.toFixed(4)}  ${cd.lo.toFixed(4)}   ${lb.toFixed(4)}      ${cd.c<lb?'YES beyond':'no, inside'}   ${cd.lo<lb?'YES beyond':'no'}`);
  }
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1)});
