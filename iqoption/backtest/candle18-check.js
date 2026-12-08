// Signal-candle size for the 18 actual live trades — was the loss/near-tie a doji or small candle?
const { chromium } = require('playwright-core');
const ASSETS = { 1971:'US500', 1978:'SOL/USD', 2270:'BTC/USD', 2432:'USD/MYR', 2436:'USD/PHP' };
const T = s => Math.floor(Date.parse(s)/1000);
const TRADES = [
  {aid:2270,dir:'HIGHER',exp:'2026-06-07T03:16:00Z',actual:'LOSS'},{aid:2432,dir:'LOWER',exp:'2026-06-07T03:21:00Z',actual:'LOSS'},
  {aid:2432,dir:'LOWER',exp:'2026-06-07T03:41:00Z',actual:'WIN'},{aid:1978,dir:'HIGHER',exp:'2026-06-07T03:46:00Z',actual:'WIN'},
  {aid:2436,dir:'LOWER',exp:'2026-06-07T04:28:00Z',actual:'WIN'},{aid:2270,dir:'HIGHER',exp:'2026-06-07T04:33:00Z',actual:'LOSS'},
  {aid:2436,dir:'LOWER',exp:'2026-06-07T04:53:00Z',actual:'WIN'},{aid:1971,dir:'HIGHER',exp:'2026-06-07T05:56:00Z',actual:'WIN'},
  {aid:2432,dir:'LOWER',exp:'2026-06-07T06:07:00Z',actual:'WIN'},{aid:1978,dir:'HIGHER',exp:'2026-06-07T06:34:00Z',actual:'LOSS'},
  {aid:1971,dir:'HIGHER',exp:'2026-06-07T06:48:00Z',actual:'LOSS'},{aid:2270,dir:'LOWER',exp:'2026-06-07T07:49:00Z',actual:'LOSS'},
  {aid:2436,dir:'LOWER',exp:'2026-06-07T07:56:00Z',actual:'WIN'},{aid:2436,dir:'HIGHER',exp:'2026-06-07T08:17:00Z',actual:'LOSS'},
  {aid:1978,dir:'LOWER',exp:'2026-06-07T08:44:00Z',actual:'LOSS'},{aid:1971,dir:'HIGHER',exp:'2026-06-07T09:13:00Z',actual:'LOSS'},
  {aid:1971,dir:'HIGHER',exp:'2026-06-07T09:29:00Z',actual:'LOSS'},{aid:2432,dir:'HIGHER',exp:'2026-06-07T09:37:00Z',actual:'LOSS'},
];
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const cand={}; for(const id in ASSETS) cand[id]=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p;try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(!id||!cand[id])return; for(const c of p.msg.candles) if(c.to-c.from===60) cand[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const nowSec=Math.floor(Date.now()/1000); let rn=0;
  for(let k=0;k<3;k++){const toK=nowSec-k*36000; for(const id of Object.keys(ASSETS)){const rid='x'+id+'-'+(++rn); reqMap[rid]=Number(id); await page.evaluate(o=>{const s=window.__btsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}}); await new Promise(r=>setTimeout(r,160));}}
  await new Promise(r=>setTimeout(r,6000));
  const med=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);const m=Math.floor(s.length/2);return s.length%2?s[m]:(s[m-1]+s[m])/2;};
  console.log('trade | asset    dir    actual | body/range (doji<0.3) | rangeRel(vs med20) | verdict');
  console.log('------|------------------------|-----------------------|--------------------|--------');
  let dojiWins=0,dojiTot=0,nonWins=0,nonTot=0;
  TRADES.forEach((t,i)=>{
    const exp=T(t.exp); const sigFrom=exp-120;  // signal/entry candle
    const m=cand[t.aid]; const sc=m.get(sigFrom); if(!sc){console.log(`#${i+1} MISSING`);return;}
    const rng=sc.h-sc.l, body=Math.abs(sc.c-sc.o); const br=rng>0?body/rng:0;
    const prior=[]; for(let s=sigFrom-60*20;s<sigFrom;s+=60){const cc=m.get(s); if(cc)prior.push(cc.h-cc.l);}
    const rr=prior.length?rng/(med(prior)||rng):1;
    const doji = br<0.3, small = rr<0.7;
    const tag = (doji?'DOJI ':'')+(small?'SMALL':((!doji)?'ok':''));
    if(doji){dojiTot++; if(t.actual==='WIN')dojiWins++;} else {nonTot++; if(t.actual==='WIN')nonWins++;}
    const flag = (i===13||i===17)?' <<< near-tie':'';
    console.log(`#${String(i+1).padStart(2)}   | ${ASSETS[t.aid].padEnd(8)} ${t.dir.padEnd(6)} ${t.actual.padEnd(4)} | ${br.toFixed(2).padStart(10)}            | ${rr.toFixed(2).padStart(10)}         | ${tag}${flag}`);
  });
  console.log(`\nDOJI signal candles (body/range<0.3): ${dojiWins}/${dojiTot} won` + (dojiTot?` (${(dojiWins/dojiTot*100).toFixed(0)}%)`:''));
  console.log(`non-doji:                              ${nonWins}/${nonTot} won` + (nonTot?` (${(nonWins/nonTot*100).toFixed(0)}%)`:''));
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
