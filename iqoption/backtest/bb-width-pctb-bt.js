// RESEARCH: Bollinger %B and Band-Width(squeeze) as entry signals. BB(20,2). breakeven 53.2%.
// PART A — %B position: every bar, bucket by %B=(C-L)/(U-L); report WR of betting HIGHER. >53.2 in a high-%B bucket = momentum edge;
//          <46.8 = reversion edge (bet LOWER). Reveals if band POSITION predicts direction (not just full breakout).
// PART B — squeeze breakout: among breakout bars (C>U or C<L), bucket by BBW=(U-L)/M relative to its 50-bar avg (squeeze<0.85, wide>1.15)
//          × BBW slope vs 3 bars ago (expanding/contracting). WR of betting WITH the breakout. Squeeze+expanding = classic vol breakout.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003); const N=20,K=2;
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bbAll(cl,n,k){const m=rollingSMA(cl,n),U=[],L=[],BW=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=BW[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;BW[i]=m[i]>0?(2*k*sd)/m[i]:null;}return {m,U,L,BW};}
const ci=(W,M)=>M?1.96*Math.sqrt((W/M)*(1-W/M)/M)*100:0;
const PCTB=[['<0',-9,0],['0-.2',0,.2],['.2-.4',.2,.4],['.4-.6',.4,.6],['.6-.8',.6,.8],['.8-1',.8,1],['>1',1,9]];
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='b'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const mk=()=>({ISw:0,ISn:0,OOSw:0,OOSn:0}); const add=(A,isIS,w)=>{if(isIS){A.ISn++;if(w)A.ISw++;}else{A.OOSn++;if(w)A.OOSw++;}};
  const pctb={}; for(const p of PCTB)pctb[p[0]]=mk();
  const sq={}; for(const s of ['squeeze','normal','wide'])for(const d of ['exp','con'])sq[s+'_'+d]=mk();
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); const n=arr.length; if(n<80)continue;
      const {m,U,L,BW}=bbAll(arr,N,K); const bwAvg=rollingSMA(BW.map(x=>x==null?0:x),50);
      for(let i=N;i<n-1;i++){ if(U[i]==null||m[i]<=0||BW[i]<BB_MIN_WIDTH)continue;
        const ce=arr[i], cs=arr[i+1]; if(cs===ce)continue; const upMove=cs>ce;
        const pb=(ce-L[i])/(U[i]-L[i]);
        // PART A: %B bucket, WR of betting HIGHER
        for(const p of PCTB){ if(pb>=p[1]&&pb<p[2]){ add(pctb[p[0]],isIS,upMove); break; } }
        // PART B: squeeze breakout
        let dir=null; if(ce>U[i])dir='HIGHER'; else if(ce<L[i])dir='LOWER'; if(!dir)continue;
        if(bwAvg[i]==null||bwAvg[i]<=0||i<3||BW[i-3]==null)continue; const ratio=BW[i]/bwAvg[i], slope=BW[i]-BW[i-3];
        const sb = ratio<0.85?'squeeze':ratio>1.15?'wide':'normal'; const db = slope>0?'exp':'con';
        add(sq[sb+'_'+db], isIS, (dir==='HIGHER')===upMove);
      }
    }
  }
  const wr=(A)=>{const cw=A.ISw+A.OOSw,cn=A.ISn+A.OOSn; return `IS ${A.ISn?(A.ISw/A.ISn*100).toFixed(2):'--'}% / OOS ${A.OOSn?(A.OOSw/A.OOSn*100).toFixed(2):'--'}% / comb ${cn?(cw/cn*100).toFixed(2):'--'}%±${ci(cw,cn).toFixed(2)} (n=${cn})`;};
  console.log(`\n=== PART A · %B position → WR of betting HIGHER · breakeven 53.2% (≤46.8% = LOWER edge) ===`);
  for(const p of PCTB)console.log(`  %B ${p[0].padEnd(5)}  ${wr(pctb[p[0]])}`);
  console.log(`\n=== PART B · squeeze breakout · WR betting WITH breakout · breakeven 53.2% ===`);
  for(const s of ['squeeze','normal','wide'])for(const d of ['exp','con'])console.log(`  ${(s+' '+d).padEnd(13)}  ${wr(sq[s+'_'+d])}`);
  console.log(`\n%B momentum edge = high-%B bucket >53.2 & consistent. Squeeze edge = squeeze_exp >53.2 & consistent.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
