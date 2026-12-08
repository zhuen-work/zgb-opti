// RESEARCH: BB_NO_DROP on vs off (band width must not be contracting vs the previous candle), head-to-head. BB20,K2 entry WR.
// width = (2K·sd)/mean per candle. nodrop = bw[i] >= bw[i-1] (not dropping). expand = bw[i] > bw[i-3] (live BB_EXPAND, on).
// Buckets: baseline (all breakouts) · expand-only (LIVE: expand on, nodrop off) · expand+nodrop (nodrop ON) · nodrop-only. vs 53.2%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const N=20,K=2;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bbw(cl,n,k){const m=rollingSMA(cl,n),U=[],L=[],BW=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=BW[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;BW[i]=m[i]>0?(2*k*sd)/m[i]:null;}return {m,U,L,BW};}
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='r'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const mk=()=>({ISw:0,ISn:0,OOSw:0,OOSn:0}); const add=(A,isIS,w)=>{if(isIS){A.ISn++;if(w)A.ISw++;}else{A.OOSn++;if(w)A.OOSw++;}};
  const acc={base:mk(),exp:mk(),expnd:mk(),nd:mk()};
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<60)continue;
      const {m,U,L,BW}=bbw(arr,N,K);
      for(let i=N+3;i<arr.length-1;i++){ if(U[i]==null||m[i]<=0||BW[i]<BB_MIN_WIDTH)continue;
        let dir=null; if(arr[i]>U[i])dir='HIGHER'; else if(arr[i]<L[i])dir='LOWER'; if(!dir)continue;
        const ce=arr[i], cs=arr[i+1]; if(cs===ce)continue; const win2=(dir==='HIGHER')===(cs>ce);
        if(BW[i-1]==null||BW[i-3]==null)continue;
        const expand = BW[i] > BW[i-3], nodrop = BW[i] >= BW[i-1];
        add(acc.base,isIS,win2);
        if(expand) add(acc.exp,isIS,win2);
        if(expand && nodrop) add(acc.expnd,isIS,win2);
        if(nodrop) add(acc.nd,isIS,win2);
      }
    }
  }
  const C=A=>[A.ISw+A.OOSw,A.ISn+A.OOSn]; const pc=(W,M)=>M?(W/M*100):0; const [bw0,bn]=C(acc.base); const baseWR=pc(bw0,bn);
  console.log(`\n=== BB_NO_DROP on vs off · BB(20,2) · breakeven 53.2% ===\n`);
  console.log(`  variant                   IS WR (n)            OOS WR (n)           combined WR (n)        %kept   Δ vs base`);
  for(const [lab,A] of [['baseline (all)',acc.base],['expand·nodrop OFF (LIVE)',acc.exp],['expand·nodrop ON',acc.expnd],['nodrop only',acc.nd]]){
    const [cw,cn]=C(A); const d=pc(cw,cn)-baseWR;
    console.log(`  ${lab.padEnd(24)} ${pc(A.ISw,A.ISn).toFixed(2)}% (${String(A.ISn).padStart(5)})   ${pc(A.OOSw,A.OOSn).toFixed(2)}% (${String(A.OOSn).padStart(5)})   ${pc(cw,cn).toFixed(2)}%±${ci(cw,cn).toFixed(2)} (${String(cn).padStart(5)})   ${(100*cn/bn).toFixed(0).padStart(3)}%    ${d>=0?'+':''}${d.toFixed(2)}pp`);
  }
  const [a,an]=C(acc.exp), [c,cn2]=C(acc.expnd); console.log(`\nnodrop ON vs OFF (both with expand): ${pc(c,cn2).toFixed(2)}% vs ${pc(a,an).toFixed(2)}% = ${(pc(c,cn2)-pc(a,an)>=0?'+':'')}${(pc(c,cn2)-pc(a,an)).toFixed(2)}pp, keeps ${(100*cn2/an).toFixed(0)}% of expand's signals. Worth it only if clearly +consistent.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
