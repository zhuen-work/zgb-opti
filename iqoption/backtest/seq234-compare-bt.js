// RESEARCH: seq2 vs seq3 vs seq4 recovery wipe rate on BB20,K2 breakout losses, L6 (5 legs), IS/OOS, SAME losses.
//   seq2 = oppD,D,oppD,D,oppD  · seq3 = oppD,D,D,D,D  (both every-other-candle: leg r at index i+2r)
//   seq4 = always D, but WAIT until the 4 most recent closed candles are ALL opposite to D, then place; legs spaced 2 candles, scan fwd.
// Entry loss at index i. opposite-to-D colour: HIGHER→RED, LOWER→GREEN. Only count an entry when all 3 schemes resolve (same denominator).
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=5;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0; const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const med=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);return s[Math.floor(s.length/2)];};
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
  // seq2/seq3: every-other-candle, leg r at index i+2r
  function seqEO(C,i,D,scheme){ for(let r=1;r<=RECLEGS;r++){ const dir=scheme==='seq2'?(r%2===1?opp(D):D):(r===1?opp(D):D); const res=settle(C,i+2*r,dir); if(res==null)return {inc:true}; if(res==='tie')continue; if(res==='win')return {wiped:false,legs:r}; } return {wiped:true,legs:RECLEGS}; }
  // seq4: wait for 4 opposite candles then bet D; legs spaced 2 candles; scan fwd up to LIMIT
  function seq4(O,C,i,D){ const want=D==='HIGHER'?'RED':'GREEN'; const n=C.length; let j=i+2,legs=0; const LIMIT=i+200;
    while(legs<RECLEGS && j<n-1 && j<=LIMIT){ let all=j>=4; if(all)for(let k=1;k<=4;k++){ if(colAt(O,C,j-k)!==want){all=false;break;} }
      if(all){ const ce=C[j],cs=C[j+1]; if(cs===ce){ j+=2; continue; } legs++; if((D==='HIGHER')===(cs>ce))return {wiped:false,legs}; j+=2; } else j++; }
    if(legs>=RECLEGS)return {wiped:true,legs:RECLEGS}; return {inc:true}; }
  const mk=()=>({s2:{w:0,n:0,L:[]},s3:{w:0,n:0,L:[]},s4:{w:0,n:0,L:[]}}); const acc={IS:mk(),OOS:mk()}; let totalLoss=0, skipped=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); if(arr.length<60)continue;
      const C=arr.map(x=>x.c), O=arr.map(x=>x.o); const B=bb(C,20,BBK);
      for(let i=20;i<C.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(C[i]>B.U[i])dir='HIGHER'; else if(C[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(settle(C,i,dir)!=='loss')continue; totalLoss++;
        const r2=seqEO(C,i,dir,'seq2'), r3=seqEO(C,i,dir,'seq3'), r4=seq4(O,C,i,dir);
        if(r2.inc||r3.inc||r4.inc){ skipped++; continue; }
        A.s2.n++; if(r2.wiped)A.s2.w++; else A.s2.L.push(r2.legs);
        A.s3.n++; if(r3.wiped)A.s3.w++; else A.s3.L.push(r3.legs);
        A.s4.n++; if(r4.wiped)A.s4.w++; else A.s4.L.push(r4.legs);
      }
    }
  }
  const wr=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)} (n=${N})`;
  console.log(`\n=== recovery WIPE RATE · seq2 vs seq3 vs seq4 · BB20,K2 losses · L6 · ${totalLoss} losses (${skipped} skipped: incomplete) ===`);
  console.log(`seq2=oppD,D,oppD,D,oppD · seq3=oppD,D,D,D,D · seq4=wait 4 opposite candles then bet D\n`);
  for(const [lab,A] of [['IS',acc.IS],['OOS',acc.OOS]]){ console.log(lab);
    for(const [k,nm] of [['s2','seq2'],['s3','seq3'],['s4','seq4']]) console.log(`  ${nm} wipe ${wr(A[k].w,A[k].n)}  · median recover-leg ${med(A[k].L)}`);
    console.log(''); }
  console.log('COMBINED');
  for(const [k,nm] of [['s2','seq2'],['s3','seq3'],['s4','seq4']]){ const W=acc.IS[k].w+acc.OOS[k].w,N=acc.IS[k].n+acc.OOS[k].n; console.log(`  ${nm} wipe ${wr(W,N)}`); }
  console.log(`\nLower wipe = lower variance (not higher EV). Weight IS/OOS consistency. seq4 fades trends — watch if it wipes MORE.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
