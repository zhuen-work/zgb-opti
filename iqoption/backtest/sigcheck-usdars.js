const { chromium } = require('playwright-core');
const ID = 2186, N = 20; // USD/ARS
const T = Date.UTC(2026,5,20,11,9,0)/1000; // s.cur of the trade (exp 11:11 - 120)
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages = b.contexts().flatMap(c=>c.pages()); const page = pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  const M = new Map(); const reqMap = {};
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl)}catch{return} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){ if(reqMap[p.request_id]!==ID)return; for(const c of p.msg.candles) if(c.to-c.from===60) M.set(c.from,c.close); } });
  await page.evaluate(()=>{if(!window.__h){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__s=this}catch(e){}return O.call(this,d)};window.__h=1}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__s&&window.__s.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  for(let blk=0;blk<3;blk++){const rid='r'+blk;reqMap[rid]=ID;await page.evaluate(o=>{const s=window.__s;if(s&&s.readyState===1)s.send(JSON.stringify(o))},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:ID,size:60,to:Math.floor(Date.now()/1000)-blk*36000,count:600,only_closed:true}}});await new Promise(r=>setTimeout(r,300));}
  await new Promise(r=>setTimeout(r,3000));
  const cl=[]; for(let k=0;k<N;k++){const v=M.get(T-k*60); if(v==null){console.log('missing candle',k);process.exit(1)} cl.push(v);}
  const mean=cl.reduce((a,b)=>a+b,0)/N; let v=0; for(const x of cl)v+=(x-mean)**2; const sd=Math.sqrt(v/N);
  const close=M.get(T); // s.cur close (the breakout candle)
  const D=(mean-close)/sd; // σ below mean (LOWER trade)
  console.log(`USD/ARS @11:09 UTC: close=${close} mean(SMA20)=${mean.toFixed(4)} sd=${sd.toFixed(5)}`);
  console.log(`σ-distance below mean: ${D.toFixed(2)}σ`);
  for(const K of [1,1.5,2,2.5,3]) console.log(`  K=${K}: lower band=${(mean-K*sd).toFixed(4)}  → close ${close < mean-K*sd ? 'BEYOND (breakout fires)' : 'inside (no breakout → blocked)'}`);
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1)});
