// RESEARCH: seq4 OLD vs NEW break-gate. BB20,K2 losses, L6 (5 legs), N=3. Per-asset (esp SOL) + overall, IS/OOS.
// seq4 places legs same-asset, bet original dir D. Signal = N consecutive OPPOSITE candles ending at the forming candle → bet next.
//   OLD: every leg fires on a plain N-run.
//   NEW: leg 1 fires on N-run; legs >=2 also require the candle BEFORE the N-run to be a BREAK (non-opposite) — wait for the trend to crack.
// Outcome per loss: recovered / wiped / incomplete(stalled past LIMIT = would 20-min re-anchor live, i.e. NOT a wipe).
// wipe% = wiped / total losses (incomplete counts as non-wipe, since re-anchor saves it). LIMIT_FWD ~ re-anchor window.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 1859:'USOUSD', 79:'EUR/JPY', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2; const N=Number(process.env.SEQ4_CANDLES||3);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=5; const LIMIT_FWD=Number(process.env.LIMIT_FWD||25);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='r'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const settle=(C,k,dir)=>{if(k+1>=C.length)return null;const ce=C[k],cs=C[k+1];if(cs===ce)return 'tie';return((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const colAt=(O,C,k)=>{const o=O[k],c=C[k];return c>o?'GREEN':c<o?'RED':'DOJI';};
  // returns 'recovered' | 'wiped' | 'incomplete'
  function seq4(O,C,i,D,N,gate){ const want=D==='HIGHER'?'RED':'GREEN'; const n=C.length; let s=i+1,legs=0; const LIM=i+LIMIT_FWD;
    while(legs<RECLEGS && s<n-1 && s<=LIM){
      let run = s>=N-1; if(run)for(let k=0;k<N;k++){ if(colAt(O,C,s-k)!==want){run=false;break;} }
      let brk = true; if(gate && legs>=1){ brk = s>=N && colAt(O,C,s-N)!==want; }   // legs>=1 = this is leg 2+; require a break candle before the N-run
      if(run && brk){ const r=settle(C,s,D); if(r==null)return 'incomplete'; if(r==='tie'){ s+=2; continue; } legs++; if(r==='win')return 'recovered'; s+=2; }
      else s++;
    }
    if(legs>=RECLEGS)return 'wiped'; return 'incomplete'; }
  const mk=()=>({old:{w:0,r:0,inc:0},neu:{w:0,r:0,inc:0}});
  const per={}; for(const id of IDS)per[ASSETS[id]]={IS:mk(),OOS:mk()}; const all={IS:mk(),OOS:mk()}; let totalLoss=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const tag=w<ISWINS?'IS':'OOS';
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK);
      for(let i=20;i<C.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(settle(C,i,dir)!=='loss')continue; totalLoss++;
        const ro=seq4(O,C,i,dir,N,false), rn2=seq4(O,C,i,dir,N,true);
        for(const acc of [all[tag], per[ASSETS[id]][tag]]){ acc.old[ro==='wiped'?'w':ro==='recovered'?'r':'inc']++; acc.neu[rn2==='wiped'?'w':rn2==='recovered'?'r':'inc']++; }
      }
    }
  }
  const tot=A=>A.old.w+A.old.r+A.old.inc; const pct=(x,t)=>t?(x/t*100).toFixed(2):'--';
  const line=(name,IS,OOS)=>{ const o={w:IS.old.w+OOS.old.w,r:IS.old.r+OOS.old.r,inc:IS.old.inc+OOS.old.inc}; const e={w:IS.neu.w+OOS.neu.w,r:IS.neu.r+OOS.neu.r,inc:IS.neu.inc+OOS.neu.inc}; const T=o.w+o.r+o.inc; if(!T)return null;
    return `  ${name.padEnd(9)} n=${String(T).padStart(5)}  OLD wipe ${pct(o.w,T)}%±${ci(o.w,T).toFixed(2)} (stall ${pct(o.inc,T)}%)  |  NEW wipe ${pct(e.w,T)}%±${ci(e.w,T).toFixed(2)} (stall ${pct(e.inc,T)}%)`; };
  console.log(`\n=== seq4 break-gate (NEW) vs OLD · N=${N} · L6 · ${totalLoss} losses · LIMIT=${LIMIT_FWD} candles (re-anchor proxy) ===`);
  console.log(`wipe% = wiped/losses (stall = would re-anchor live, counts as NON-wipe). Lower NEW wipe = break-gate helps.\n`);
  console.log(line('ALL', all.IS, all.OOS));
  console.log('  --- per asset ---');
  const rows=IDS.map(id=>({nm:ASSETS[id],p:per[ASSETS[id]]})).filter(x=>tot(x.p.IS)+tot(x.p.OOS)>50);
  rows.sort((a,b)=>{const bw=(b.p.IS.old.w+b.p.OOS.old.w); const aw=(a.p.IS.old.w+a.p.OOS.old.w); return bw-aw;});
  for(const x of rows){ const l=line(x.nm,x.p.IS,x.p.OOS); if(l)console.log(l); }
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
