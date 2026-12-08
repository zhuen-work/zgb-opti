// GOAL push: can {FR40,SOL,AUS200}×hours{6,11,21,22} + TREND-ALIGNMENT (MA60) clear 53.2%? Fresh offsets, IS/OOS.
// trend-aligned = HIGHER breakout only if close>MA60 (with the bigger trend); LOWER only if close<MA60. counter = opposite.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'3,10,17,24,31,38,45,52').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const N=20, K=2;
const GOOD_HOURS=new Set([6,11,21,22]); const GOOD_ASSETS=new Set([2045,1978,2048]);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bbStats(cl,n){const m=rollingSMA(cl,n),SD=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){SD[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;SD[i]=Math.sqrt(s/n);}return {m,SD};}
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,c.close);}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='w'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const mk=()=>({ISw:0,ISn:0,OOSw:0,OOSn:0}); const acc={conc:mk(),aligned:mk(),counter:mk()};
  const addr=(A,isIS,win)=>{if(isIS){A.ISn++;if(win)A.ISw++;}else{A.OOSn++;if(win)A.OOSw++;}};
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const nid=Number(id); if(!GOOD_ASSETS.has(nid))continue;
      const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]); if(arr.length<70)continue;
      const cl=arr.map(e=>e[1]), fr=arr.map(e=>e[0]); const {m,SD}=bbStats(cl,N); const ma60=rollingSMA(cl,60);
      for(let i=N;i<arr.length-1;i++){ if(m[i]==null||SD[i]==null||ma60[i]==null)continue; const mean=m[i]; if(mean<=0)continue;
        const bw=K*SD[i]; if(bw/mean<BB_MIN_WIDTH)continue; const U=mean+bw, L=mean-bw;
        let dir=null; if(cl[i]>U)dir='HIGHER'; else if(cl[i]<L)dir='LOWER'; if(!dir)continue;
        const h=new Date(fr[i]*1000).getUTCHours(); if(!GOOD_HOURS.has(h))continue;
        const ce=cl[i], cs=cl[i+1]; if(cs===ce)continue; const win2=(dir==='HIGHER')===(cs>ce);
        addr(acc.conc,isIS,win2);
        const aligned=(dir==='HIGHER')===(cl[i]>ma60[i]);
        if(aligned) addr(acc.aligned,isIS,win2); else addr(acc.counter,isIS,win2);
      }
    }
  }
  const pc=(W,M)=>M?(W/M*100):0;
  console.log(`\n=== {FR40,SOL,AUS200}×hours{6,11,21,22} + MA60 trend split · fresh offsets · breakeven 53.2% ===\n`);
  console.log(`  variant                 IS (n)            OOS (n)           combined`);
  for(const [lab,A] of [['concentrated (all)',acc.conc],['+ trend-ALIGNED',acc.aligned],['+ counter-trend',acc.counter]]){ const cw=A.ISw+A.OOSw,cn=A.ISn+A.OOSn;
    const flag=(pc(cw,cn)>53.2 && pc(A.ISw,A.ISn)>51 && pc(A.OOSw,A.OOSn)>51)?'  ★EDGE':'';
    console.log(`  ${lab.padEnd(22)}  ${pc(A.ISw,A.ISn).toFixed(2)}%(${String(A.ISn).padStart(4)})   ${pc(A.OOSw,A.OOSn).toFixed(2)}%(${String(A.OOSn).padStart(4)})   ${pc(cw,cn).toFixed(2)}%±${ci(cw,cn).toFixed(2)}(${cn})${flag}`);
  }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
