// FULL SYSTEM: combine the real 10x20 entry stream (~49% WR) with martingale + same-asset seq recovery, end to end.
// Walks real candles per asset: when flat, take the next 10x20 signal (entry, signal dir). Win -> clean win, reset.
// Loss -> recovery: every-other-candle, same asset, seq direction, escalating stake (×MULT) until a win (recovery win,
// reset) or MAXLEGS consecutive losses (WIPE). P&L in BASE-STAKE UNITS (payout 0.88): +stake*payout on a win leg,
// -stake on a loss leg. Reports per sequence: round breakdown, net units, EV/round, rounds-per-wipe. This is the bottom line.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16), PB_SEP=0.0003;
const OFFSETS=(process.env.OFFSETS||'0,7').split(',').map(Number);
const PAYOUT=Number(process.env.PAYOUT||0.88), MULT=Number(process.env.MULT||2.15), MAXLEGS=Number(process.env.MAXLEGS||5);  // L5 = entry + 4 recovery
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function psarSar(h,l){const n=h.length;const sar=new Array(n).fill(null);if(n<2)return sar;let ep,af,t,s;s=l[0];ep=h[0];af=0.02;t='UP';sar[0]=s;for(let i=1;i<n;i++){let ns=s+af*(ep-s);if(t==='UP'){ns=Math.min(ns,l[i-1],i>=2?l[i-2]:l[i-1]);if(l[i]<ns){t='DOWN';s=ep;ep=l[i];af=0.02;}else{s=ns;if(h[i]>ep){ep=h[i];af=Math.min(af+0.02,0.2);}}}else{ns=Math.max(ns,h[i-1],i>=2?h[i-2]:h[i-1]);if(h[i]>ns){t='UP';s=ep;ep=h[i];af=0.02;}else{s=ns;if(l[i]<ep){ep=l[i];af=Math.min(af+0.02,0.2);}}}sar[i]=s;}return sar;}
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='f'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const stat={1:null,2:null,3:null}; for(const s of [1,2,3]) stat[s]={rounds:0,clean:0,recov:0,wipe:0,pnl:0};
  let signalsSeen=0;
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]);
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),hi=arr.map(c=>c.h),lo=arr.map(c=>c.l);
      const m9=rollingSMA(cl,9),m10=rollingSMA(cl,10),m20=rollingSMA(cl,20),m60=rollingSMA(cl,60),hist=macdHistArr(cl),sar=psarSar(hi,lo);
      const col=arr.map(c=>c.c>c.o?'G':(c.c<c.o?'R':'-'));
      const isSig=(i)=>{ if(m9[i]==null||m60[i]==null)return null; const c=cl[i],h=hi[i],l=lo[i];
        const sd=m10[i]<m20[i]&&(m20[i]-m10[i])/m20[i]>PB_SEP&&m20[i]<m60[i], su=m10[i]>m20[i]&&(m10[i]-m20[i])/m20[i]>PB_SEP&&m20[i]>m60[i];
        let dir=null; if(sd){ if(c<m10[i]&&h>=m10[i])dir='LOWER'; else if(c<m9[i]&&h>=m9[i])dir='LOWER'; } else if(su){ if(c>m10[i]&&l<=m10[i])dir='HIGHER'; else if(c>m9[i]&&l<=m9[i])dir='HIGHER'; }
        if(!dir)return null; const sig=col[i],pv=col[i-1],pp=col[i-2];
        const sok=dir==='HIGHER'?sig==='R':sig==='G', pok=dir==='HIGHER'?pv==='G':pv==='R', ppok=(pp==='G'||pp==='R'); if(!(sok&&pok&&ppok))return null;
        if(sar[i-1]!=null&&!(dir==='HIGHER'?c>sar[i-1]:c<sar[i-1]))return null; if(hist[i]!=null&&!(dir==='HIGHER'?hist[i]>0:hist[i]<0))return null;
        return dir; };
      // simulate per sequence independently over the SAME signal stream
      for(const seq of [1,2,3]){ const S=stat[seq]; let i=60;
        while(i<arr.length-2){ const dir=isSig(i); if(!dir){ i++; continue; }
          if(seq===2&&w>=0&&S.rounds===0){} // noop
          if(cl[i+1]===cl[i]){ i++; continue; }
          if(seq===1&&false){}
          // count signals once (use seq2 pass as the canonical counter)
          if(seq===2) signalsSeen++;
          S.rounds++;
          // ENTRY
          let stake=1, pnl=0;
          const entryWin=(dir==='HIGHER')===(cl[i+1]>cl[i]);
          if(entryWin){ S.clean++; S.pnl+=stake*PAYOUT; i+=2; continue; }
          pnl-=stake; let resolved=false;
          // RECOVERY legs (MAXLEGS-1 of them), every other candle, same asset, seq dir
          for(let r=0;r<MAXLEGS-1;r++){ const ei=i+2*(r+1), si=ei+1; if(si>=arr.length){ resolved='incomplete'; break; }
            stake*=MULT;
            if(cl[si]===cl[ei]) { r--; continue; }   // tie: refund, repeat leg (bounded by array end via si check)
            const rd=stepDir(seq,r,dir);
            if((rd==='HIGHER')===(cl[si]>cl[ei])){ pnl+=stake*PAYOUT; S.recov++; resolved=true; i=si+1; break; }
            else pnl-=stake;
          }
          if(resolved==='incomplete'){ S.rounds--; break; }   // ran off the end; drop partial round
          if(!resolved){ S.wipe++; i=i+2*(MAXLEGS-1)+1; }      // wiped all legs
          S.pnl+=pnl;
        }
      }
    }
  }
  console.log(`\n=== FULL SYSTEM: 10x20 entry + martingale + same-asset seq recovery · L${MAXLEGS} · payout ${PAYOUT} · ${signalsSeen} entry-signals ===`);
  console.log(`  seq | rounds | clean win | recov win |  wipe  | net (base units) | EV/round | rounds per wipe`);
  console.log(`  ----|--------|-----------|-----------|--------|------------------|----------|----------------`);
  for(const seq of [1,2,3]){ const S=stat[seq]; const R=S.rounds;
    const cw=(S.clean/R*100), rw=(S.recov/R*100), wp=(S.wipe/R*100), ev=S.pnl/R;
    console.log(`  seq${seq}| ${String(R).padStart(6)} | ${(cw.toFixed(1)+'%').padStart(9)} | ${(rw.toFixed(1)+'%').padStart(9)} | ${(wp.toFixed(2)+'%').padStart(6)} | ${S.pnl.toFixed(1).padStart(16)} | ${ev.toFixed(3).padStart(8)} | ${(S.wipe?(R/S.wipe).toFixed(0):'∞').padStart(14)}`);
  }
  console.log(`\nEV/round in base-stake units (e.g. base=$2.62 at L5 on $100). Negative EV = bleeds; the seq only shifts wipe%/variance.`);
  console.log(`A wipe costs ~${(()=>{let s=1,t=0;for(let r=0;r<MAXLEGS;r++){t+=s;s*=MULT;}return t.toFixed(0);})()} base units; a win pays +${PAYOUT}. That asymmetry is the whole story.`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
