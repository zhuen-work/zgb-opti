// RESEARCH: BB20,K2 breakout + "skip if 3 same-colour candles in a row" exhaustion filter. IS/OOS, vs 53.2%.
// At signal candle i: if colour(i)==colour(i-1)==colour(i-2) (3 same-colour run, non-doji) → SKIP the entry.
//   baseline = all breakout signals
//   kept     = signals where the run is NOT 3-same (what we'd actually trade)
//   skipped  = signals dropped by the filter (the 3-in-a-row ones) — want these WORSE than baseline to justify dropping
// Bet direction stays = breakout direction. Settlement close[i]→close[i+1].
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const N=20, K=2;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bbStats(cl,n){const m=rollingSMA(cl,n),SD=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){SD[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;SD[i]=Math.sqrt(s/n);}return {m,SD};}
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
const col=k=>{const d=k.c-k.o; return d>0?1:d<0?-1:0;}; // 1 green, -1 red, 0 doji
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='t'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const mk=()=>({ISw:0,ISn:0,OOSw:0,OOSn:0}); const acc={base:mk(),kept:mk(),skip:mk()};
  const add=(A,isIS,win)=>{if(isIS){A.ISn++;if(win)A.ISw++;}else{A.OOSn++;if(win)A.OOSw++;}};
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<40)continue;
      const cl=arr.map(c=>c.c); const {m,SD}=bbStats(cl,N);
      for(let i=N;i<arr.length-1;i++){ if(m[i]==null||SD[i]==null)continue; const mean=m[i]; if(mean<=0)continue;
        if((K*SD[i])/mean<BB_MIN_WIDTH)continue;
        const U=mean+K*SD[i], L=mean-K*SD[i]; let dir=null; if(cl[i]>U)dir='HIGHER'; else if(cl[i]<L)dir='LOWER'; if(!dir)continue;
        const ce=cl[i], cs=arr[i+1].c; if(cs===ce)continue;
        const win=(dir==='HIGHER')===(cs>ce);
        const c0=col(arr[i]), c1=col(arr[i-1]), c2=col(arr[i-2]);
        const threeRun = (c0!==0 && c0===c1 && c1===c2);  // 3 same-colour candles in a row ending at signal
        add(acc.base,isIS,win);
        if(threeRun) add(acc.skip,isIS,win); else add(acc.kept,isIS,win);
      }
    }
  }
  const wr=(W,M)=>`${M?(W/M*100).toFixed(2):'--'}%±${ci(W,M).toFixed(2)}`;
  console.log(`\n=== BB20,K2 breakout + skip-if-3-same-colour-in-a-row · breakeven 53.2% · IS=${ISWINS}/OOS=${OFFSETS.length-ISWINS} ===\n`);
  console.log(`  bucket     IS win-rate (n)            OOS win-rate (n)           combined`);
  for(const [lab,A] of [['baseline',acc.base],['kept',acc.kept],['skipped',acc.skip]]){ const cw=A.ISw+A.OOSw, cn=A.ISn+A.OOSn;
    console.log(`  ${lab.padEnd(9)}  ${wr(A.ISw,A.ISn).padEnd(13)} (n=${String(A.ISn).padStart(5)})   ${wr(A.OOSw,A.OOSn).padEnd(13)} (n=${String(A.OOSn).padStart(5)})   ${wr(cw,cn)} (n=${cn})`);
  }
  const kc=acc.kept.ISw+acc.kept.OOSw, kn=acc.kept.ISn+acc.kept.OOSn, sc=acc.skip.ISw+acc.skip.OOSw, sn=acc.skip.ISn+acc.skip.OOSn, bn=acc.base.ISn+acc.base.OOSn;
  console.log(`\nFilter helps only if KEPT > baseline AND consistent IS/OOS. Skipped = ${sn} of ${bn} signals (${(100*sn/bn).toFixed(1)}%) dropped.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
