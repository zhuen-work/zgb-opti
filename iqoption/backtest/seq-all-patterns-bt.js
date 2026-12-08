// RESEARCH: ALL 32 recovery direction patterns (5 legs, each D=original or O=opposite) — wipe rate on BB20,K2 losses, L6, IS/OOS.
// Same asset, every-other-candle: leg r settles at entryFrom+120*r. Pattern string e.g. "ODDDD". Ranked by combined wipe (lower=better).
// Named: DDDDD=seq1 · ODODO=seq2 · ODDDD=seq3(default) · OOOOO=seq3-old(fixed-opp). EV identical across all — this is variance shape only.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=2;
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const RECLEGS=5;
const NAMES={'DDDDD':'seq1','ODODO':'seq2','ODDDD':'seq3*','OOOOO':'seq3-old','DODOD':'alt-from-D','OODDD':'alt2-then-same'};
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
// 32 patterns as arrays of bits (1=opposite). leg r uses pattern[r-1].
const PATS=[]; for(let p=0;p<32;p++){ const bits=[]; for(let r=0;r<5;r++)bits.push((p>>r)&1); PATS.push(bits); }
const pstr=bits=>bits.map(b=>b?'O':'D').join('');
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='a'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const settle=(M,Te,dir)=>{const ce=M.get(Te),cs=M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return ((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const inv=r=> r==='win'?'loss': r==='loss'?'win': r; // O = invert D's result; tie/null unchanged
  const acc=PATS.map(()=>({ISw:0,ISn:0,OOSw:0,OOSn:0})); let totalLoss=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]); if(arr.length<40)continue; const M=win[id];
      const cl=arr.map(e=>e[1]); const B=bb(cl,20,BBK);
      for(let i=20;i<arr.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue; let dir=null; if(cl[i]>B.U[i])dir='HIGHER'; else if(cl[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(settle(M,arr[i][0],dir)!=='loss')continue; totalLoss++;
        // precompute original-dir result per leg
        const dRes=[]; for(let r=1;r<=RECLEGS;r++)dRes[r-1]=settle(M, arr[i][0]+120*r, dir);
        for(let pi=0;pi<32;pi++){ const bits=PATS[pi]; let wiped=true, inc=false;
          for(let r=0;r<RECLEGS;r++){ let res=dRes[r]; if(res==null){inc=true;break;} if(bits[r])res=inv(res); if(res==='tie')continue; if(res==='win'){wiped=false;break;} }
          if(inc)continue; const A=acc[pi]; if(isIS){A.ISn++;if(wiped)A.ISw++;}else{A.OOSn++;if(wiped)A.OOSw++;} }
      }
    }
  }
  const pc=(W,N)=>N?(W/N*100):0;
  const rows=PATS.map((bits,pi)=>{const A=acc[pi]; const cw=A.ISw+A.OOSw,cn=A.ISn+A.OOSn; return {s:pstr(bits),IS:pc(A.ISw,A.ISn),OOS:pc(A.OOSw,A.OOSn),comb:pc(cw,cn),cn,A,swing:Math.abs(pc(A.ISw,A.ISn)-pc(A.OOSw,A.OOSn))};});
  rows.sort((a,b)=>a.comb-b.comb);
  console.log(`\n=== ALL 32 recovery patterns · BB20,K2 losses · L6 · ${totalLoss} losses · ranked by wipe rate (lower=better) ===`);
  console.log(`pattern = legs 1-5, D=original dir / O=opposite\n`);
  console.log(`  rank  pattern  name            IS wipe   OOS wipe  combined±CI       IS↔OOS swing`);
  rows.forEach((r,k)=>{ const nm=NAMES[r.s]||''; console.log(`  ${String(k+1).padStart(2)}.   ${r.s}    ${nm.padEnd(14)}  ${r.IS.toFixed(2)}%   ${r.OOS.toFixed(2)}%   ${r.comb.toFixed(2)}%±${ci(r.A.ISw+r.A.OOSw,r.cn).toFixed(2)}   ${r.swing.toFixed(2)}pp`); });
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
