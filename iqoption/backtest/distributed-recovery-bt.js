// RESEARCH: "distributed" recovery vs current same-asset chain — for BB-breakout entries, recovery direction = SEQ2 throughout.
// CURRENT (same-asset seq2): all 5 L5 legs re-enter the SAME asset every-other-candle, alternating dir (oppD,D,oppD,D).
// PROPOSED (distributed, per user 2026-06-13, STILL seq2 dirs): max 2 legs per setup, then re-anchor to a fresh BB signal:
//   L1 entry(A) loss → L2 same-asset A alternate (oppD) → [loss] → L3 NEXT BB signal(B), bet D on B's candle → [loss]
//   → L4 same-asset B alternate (oppD) → [loss, 4-in-a-row] → L5 NEXT BB signal(C), all-in, bet D → win or wipe.
//   Direction pattern is seq2 (oppD,D,oppD,D) — only WHERE/WHEN each leg lands differs (signal-anchored, not chained).
// Idea: re-anchoring to fresh signals de-correlates legs so one asset's trend can't kill all 5. Compare wipe + minutes.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16); const BBK=Number(process.env.BBK||2);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const BB_MIN_WIDTH=Number(process.env.BB_MIN_WIDTH||0.0003);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[],W=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=W[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;W[i]=m[i]>0?(k*sd)/m[i]:0;}return {U,L,W};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const opp=d=>d==='HIGHER'?'LOWER':'HIGHER';
const med=a=>{if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);return s[Math.floor(s.length/2)];};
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
    for(let k=0;k<BLOCKS;k++){const toK=baseTo-k*36000;for(const id of IDS){const rid='d'+id+'-'+(++rn);reqMap[rid]=Number(id);
      await page.evaluate(o=>{const s=window.__btsock;if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:Number(id),size:60,to:toK,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,150));}}await new Promise(r=>setTimeout(r,5000));return c;}
  const settle=(M,Te,dir)=>{const ce=M.get(Te),cs=M.get(Te+60);if(ce==null||cs==null)return null;if(cs===ce)return 'tie';return ((dir==='HIGHER')===(cs>ce))?'win':'loss';};
  const acc={IS:mk(),OOS:mk()}; let totalLoss=0;
  function mk(){return {sameW:0,sameN:0,distW:0,distN:0,distT:[]};}
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const A=w<ISWINS?acc.IS:acc.OOS;
    const cmap={}; for(const id of IDS){ cmap[id]=new Map(); for(const [from,v] of win[id]) cmap[id].set(from,v.c); }
    const allSigs=[];
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<40)continue;
      const cl=arr.map(c=>c.c); const B=bb(cl,20,BBK);
      for(let i=20;i<arr.length-1;i++){ if(B.U[i]==null||B.W[i]<BB_MIN_WIDTH)continue;
        let dir=null; if(cl[i]>B.U[i])dir='HIGHER'; else if(cl[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        allSigs.push({from:arr[i].from, asset:id, dir}); } }
    allSigs.sort((a,b)=>a.from-b.from);
    const nextSig=(t)=>{ for(const s of allSigs) if(s.from>t) return s; return null; };
    // same-asset leg: from the SETUP's entry candle, recovery candle = entryFrom+120*k; advance past ties. Returns {res,endT}
    const sameLeg=(Mx,entryFrom,dir)=>{ for(let k=1;k<=4;k++){ const Te=entryFrom+120*k; const r=settle(Mx,Te,dir); if(r==null)return {res:null}; if(r==='tie')continue; return {res:r,endT:Te+60}; } return {res:null}; };
    // signal leg: next non-tie BB signal after t, bet `dir` on its candle. Returns {res,endT}
    const sigLeg=(t,dir)=>{ let tt=t; for(let g=0;g<25;g++){ const sg=nextSig(tt); if(!sg)return {res:null}; const r=settle(cmap[sg.asset],sg.from,dir); if(r==null)return {res:null}; if(r==='tie'){tt=sg.from;continue;} return {res:r,endT:sg.from+60}; } return {res:null}; };
    for(const s of allSigs){ const M=cmap[s.asset]; if(settle(M,s.from,s.dir)!=='loss')continue; totalLoss++; const D=s.dir, oD=opp(s.dir);
      // ---- CURRENT: same-asset seq2, 5 legs ----
      { let wiped=true, inc=false; for(let r=0;r<4;r++){ const rr=settle(M,s.from+120*(r+1), r%2===0?oD:D); if(rr==null){inc=true;break;} if(rr==='tie')continue; if(rr==='win'){wiped=false;break;} }
        if(!inc){ A.sameN++; if(wiped)A.sameW++; } }
      // ---- PROPOSED: distributed, seq2 dirs (oD,D,oD,D), re-anchor every 2 legs ----
      { let inc=false, wiped=null, mins=0;
        const l2=sameLeg(M,s.from,oD);                              // L2: A alternate (oD)
        if(l2.res==null) inc=true;
        else if(l2.res==='win'){ wiped=false; mins=(l2.endT-s.from)/60; }
        else { const l3=sigLeg(l2.endT,D);                          // L3: next signal, bet D
          if(l3.res==null) inc=true;
          else if(l3.res==='win'){ wiped=false; mins=(l3.endT-s.from)/60; }
          else { const sB=nextSig(l2.endT);                          // L4: alternate (oD) on B (the L3 signal's asset)
            const l4=sameLeg(cmap[sB.asset], sB.from, oD);
            if(l4.res==null) inc=true;
            else if(l4.res==='win'){ wiped=false; mins=(l4.endT-s.from)/60; }
            else { const l5=sigLeg(l4.endT,D);                       // L5: next signal, all-in, bet D
              if(l5.res==null) inc=true;
              else if(l5.res==='win'){ wiped=false; mins=(l5.endT-s.from)/60; }
              else { wiped=true; mins=(l5.endT-s.from)/60; } } } }
        if(!inc && wiped!=null){ A.distN++; if(wiped)A.distW++; else A.distT.push(mins); } }
    }
  }
  const wr=(W,N)=>`${N?(W/N*100).toFixed(2):'--'}%±${ci(W,N).toFixed(2)} (n=${N})`;
  console.log(`\n=== DISTRIBUTED vs SAME-ASSET recovery · BB-breakout · seq2 dirs · ${totalLoss} losses · L5 ===`);
  for(const [lab,A] of [['IS',acc.IS],['OOS',acc.OOS]]){
    console.log(`\n${lab}`);
    console.log(`  same-asset seq2 (current): wipe ${wr(A.sameW,A.sameN)}  · ~2 min/leg (every-other-candle)`);
    console.log(`  distributed (proposed):    wipe ${wr(A.distW,A.distN)}  · median resolve ${med(A.distT).toFixed(1)} min`);
  }
  console.log(`\nLower wipe = better. Distributed trades longer (signal-waited) recovery for de-correlated legs — does wipe drop?`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
