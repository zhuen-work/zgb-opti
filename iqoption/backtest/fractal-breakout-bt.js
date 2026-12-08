// RESEARCH: FRACTAL BAND BREAKOUT entry WR. Williams fractals (side S): up-fractal = high[i] strictly > high[i±1..S];
// down-fractal = low[i] strictly < low[i±1..S]; confirmed S bars later. Track last confirmed up/down fractal levels (the "band").
// Signal at bar j: close CROSSES above last up-fractal high → HIGHER; below last down-fractal low → LOWER. Bet WITH breakout.
// Settle close[j]→close[j+1]. Skip if band width (up-down)/close < MIN_WIDTH (flat pegged assets). Test S=1,2,3. vs 53.2% & BB~50.5%.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const MIN_WIDTH=Number(process.env.MIN_WIDTH||0.0006); const SIDES=[1,2,3];
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let cur=null; const reqMap={};
  client.on('Network.webSocketFrameReceived',e=>{const pl=e.response&&e.response.payloadData;if(typeof pl!=='string')return;let p;try{p=JSON.parse(pl);}catch{return;}if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id];if(!id||!cur[id])return;for(const c of p.msg.candles)if(c.to-c.from===60)cur[id].set(c.from,{h:c.max,l:c.min,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<30;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1));if(ok)break;await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  async function grab(off){const c={};for(const id of IDS)c[id]=new Map();cur=c;const baseTo=Math.floor(Date.now()/1000)-off*86400;
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='f'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const mk=()=>({ISw:0,ISn:0,OOSw:0,OOSn:0}); const acc={}; for(const S of SIDES)acc[S]=mk();
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const isIS=w<ISWINS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>e[1]); const n=arr.length; if(n<60)continue;
      const H=arr.map(c=>c.h), L=arr.map(c=>c.l), C=arr.map(c=>c.c);
      for(const S of SIDES){
        // up/down fractal flags
        const up=new Array(n).fill(false), dn=new Array(n).fill(false);
        for(let i=S;i<n-S;i++){ let u=true,d=true; for(let k=1;k<=S;k++){ if(!(H[i]>H[i-k]&&H[i]>H[i+k]))u=false; if(!(L[i]<L[i-k]&&L[i]<L[i+k]))d=false; } up[i]=u; dn[i]=d; }
        let lastUp=null,lastDn=null; const A=acc[S];
        for(let j=S+1;j<n-1;j++){ // update fractals confirmed by bar j (fractal at j-S now has both sides)
          if(up[j-S])lastUp=H[j-S]; if(dn[j-S])lastDn=L[j-S];
          if(lastUp==null||lastDn==null||C[j]<=0)continue; if((lastUp-lastDn)/C[j]<MIN_WIDTH)continue;
          let dir=null; if(C[j]>lastUp && C[j-1]<=lastUp)dir='HIGHER'; else if(C[j]<lastDn && C[j-1]>=lastDn)dir='LOWER'; if(!dir)continue;
          const ce=C[j], cs=C[j+1]; if(cs===ce)continue; const win2=(dir==='HIGHER')===(cs>ce);
          if(isIS){A.ISn++;if(win2)A.ISw++;}else{A.OOSn++;if(win2)A.OOSw++;}
        }
      }
    }
  }
  const wr=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)}`;
  console.log(`\n=== FRACTAL BAND BREAKOUT entry WR · breakeven 53.2% (BB breakout ~50.5%) · MIN_WIDTH ${MIN_WIDTH} ===\n`);
  console.log(`  side  IS win-rate (n)            OOS win-rate (n)           combined`);
  for(const S of SIDES){ const A=acc[S]; const cw=A.ISw+A.OOSw, cn=A.ISn+A.OOSn;
    console.log(`  ${S}     ${wr(A.ISw,A.ISn).padEnd(13)} (n=${String(A.ISn).padStart(5)})   ${wr(A.OOSw,A.OOSn).padEnd(13)} (n=${String(A.OOSn).padStart(5)})   ${wr(cw,cn)} (n=${cn})`);
  }
  console.log(`\nside = bars each side of the fractal pivot (2 = classic Williams). Above 53.2% AND IS/OOS-consistent = real.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
