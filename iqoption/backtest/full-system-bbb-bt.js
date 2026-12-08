// FULL SYSTEM with BB-BREAKOUT entry (best base, ~50.3%) + martingale + SAME-ASSET seq recovery. Which seq is best?
// Flat -> next BB breakout signal (close beyond band, bet WITH it). Win -> clean win. Loss -> same-asset recovery,
// every-other-candle, seq direction, ×MULT stake, until win or MAXLEGS losses (wipe). P&L in base units (payout 0.88).
// Compares seq1/2/3. Same signal stream per seq (independent sims). Reports round breakdown, net, EV/round, rounds/wipe.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number);
const PAYOUT=Number(process.env.PAYOUT||0.88), MULT=Number(process.env.MULT||2.15), MAXLEGS=Number(process.env.MAXLEGS||5), BBK=Number(process.env.BBK||2);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;}return {U,L};}
const stepDir=(seq,r,orig)=>{const opp=orig==='HIGHER'?'LOWER':'HIGHER'; return seq===1?orig : seq===3?opp : (r%2===0?opp:orig);};
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{o:c.open,h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='c'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const stat={}; for(const s of [1,2,3]) stat[s]={rounds:0,clean:0,recov:0,wipe:0,pnl:0}; let signals=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]);
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c); const B=bb(cl,20,BBK);
      const sigAt=(i)=>{ if(B.U[i]==null)return null; if(cl[i]>B.U[i])return 'HIGHER'; if(cl[i]<B.L[i])return 'LOWER'; return null; };
      for(const seq of [1,2,3]){ const S=stat[seq]; let i=20;
        while(i<arr.length-2){ const dir=sigAt(i); if(!dir){ i++; continue; }
          if(cl[i+1]===cl[i]){ i++; continue; }
          if(seq===2) signals++;
          S.rounds++; let stake=1, pnl=0;
          if((dir==='HIGHER')===(cl[i+1]>cl[i])){ S.clean++; S.pnl+=stake*PAYOUT; i+=2; continue; }
          pnl-=stake; let resolved=false, leg=0, j=i+2;
          while(leg<MAXLEGS-1){ const ei=j, si=j+1; if(si>=arr.length){ resolved='inc'; break; }
            if(cl[si]===cl[ei]){ j+=2; continue; }                 // tie: refund, advance a slot (index always moves -> no infinite loop)
            stake*=MULT; const rd=stepDir(seq,leg,dir);
            if((rd==='HIGHER')===(cl[si]>cl[ei])){ pnl+=stake*PAYOUT; S.recov++; resolved=true; i=si+1; break; }
            else { pnl-=stake; leg++; j+=2; }
          }
          if(resolved==='inc'){ S.rounds--; break; }
          if(!resolved){ S.wipe++; i=i+2*(MAXLEGS-1)+1; }
          S.pnl+=pnl;
        }
      }
    }
  }
  console.log(`\n=== FULL SYSTEM: BB-BREAKOUT entry + same-asset seq recovery · L${MAXLEGS} · payout ${PAYOUT} · ${signals} signals ===`);
  console.log(`  seq | rounds | clean win | recov win |  wipe  | net (units) | EV/round | rounds per wipe`);
  console.log(`  ----|--------|-----------|-----------|--------|-------------|----------|----------------`);
  for(const seq of [1,2,3]){ const S=stat[seq], R=S.rounds;
    console.log(`  seq${seq}| ${String(R).padStart(6)} | ${((S.clean/R*100).toFixed(1)+'%').padStart(9)} | ${((S.recov/R*100).toFixed(1)+'%').padStart(9)} | ${((S.wipe/R*100).toFixed(2)+'%').padStart(6)} | ${S.pnl.toFixed(1).padStart(11)} | ${(S.pnl/R).toFixed(3).padStart(8)} | ${(S.wipe?(R/S.wipe).toFixed(0):'inf').padStart(14)}`);
  }
  console.log(`\nWhich seq lowest wipe / best EV? (EV still negative — entry is ~50.3%, below ${(100/(1+PAYOUT)).toFixed(1)}% breakeven.)`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
