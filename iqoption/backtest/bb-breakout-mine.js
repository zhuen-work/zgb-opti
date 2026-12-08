// BB BREAKOUT DEEP-DIVE: Bollinger breakout was the best base in the tournament (~50.4%, beats coin + beats 10x20, but
// ~2.7pp under the 53.19% breakeven). Can conditioning amplify its momentum sliver above breakeven? Signal = close beyond
// the band (HIGHER above upper / LOWER below lower), betting WITH the breakout. Slice by breakout magnitude, band width
// (squeeze), body size, MACD agreement, volatility. Report WR ± CI IS/OOS; FLAG any bucket whose lower-CI > breakeven both.
const { chromium } = require('playwright-core');
const ASSETS = { 1857:'XAUUSD', 1973:'US30', 1978:'SOL/USD', 2048:'AUS200', 2434:'USD/VND', 2045:'FR40', 1941:'ETH/USD', 2186:'USD/ARS', 2188:'USD/DOP' };
const IDS=Object.keys(ASSETS); const BLOCKS=Number(process.env.BLOCKS||16);
const OFFSETS=(process.env.OFFSETS||'0,7,14,21,28,35,42,49').split(',').map(Number); const ISWINS=Number(process.env.ISWINS||4);
const PAYOUT=Number(process.env.PAYOUT||0.88); const BE=1/(1+PAYOUT)*100; const BBK=Number(process.env.BBK||2);
const rollingSMA=(a,n)=>{const o=new Array(a.length).fill(null);let s=0;for(let i=0;i<a.length;i++){s+=a[i];if(i>=n)s-=a[i-n];if(i>=n-1)o[i]=s/n;}return o;};
const emaArr=(a,n)=>{const k=2/(n+1);const o=[];let e=a[0];for(let i=0;i<a.length;i++){e=i?a[i]*k+e*(1-k):a[0];o.push(e);}return o;};
const macdHistArr=cl=>{const e12=emaArr(cl,12),e26=emaArr(cl,26);const ml=cl.map((_,i)=>e12[i]-e26[i]);const sg=emaArr(ml,9);return cl.map((_,i)=>cl.length<35?null:ml[i]-sg[i]);};
function bb(cl,n=20,k=2){const m=rollingSMA(cl,n),U=[],L=[];for(let i=0;i<cl.length;i++){if(i<n-1||m[i]==null){U[i]=L[i]=null;continue;}let s=0;for(let j=i-n+1;j<=i;j++)s+=(cl[j]-m[i])**2;const sd=Math.sqrt(s/n);U[i]=m[i]+k*sd;L[i]=m[i]-k*sd;}return {U,L,m};}
const ci=(W,N)=>N?1.96*Math.sqrt((W/N)*(1-W/N)/N)*100:0;
const terc=(arr,key)=>{const v=arr.map(x=>x[key]).sort((a,b)=>a-b);return [v[Math.floor(v.length/3)], v[Math.floor(2*v.length/3)]];};
const wrOf=L=>{const W=L.reduce((s,x)=>s+x.win,0),N=L.length;return {W,N,pct:N?W/N*100:0,ci:ci(W,N)};};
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
  const IS=[],OOS=[];
  for(let w=0;w<OFFSETS.length;w++){ console.log(`fetching ${OFFSETS[w]}d...`); const win=await grab(OFFSETS[w]); const dst=w<ISWINS?IS:OOS;
    for(const id of IDS){ const arr=[...win[id].entries()].sort((a,b)=>a[0]-b[0]).map(e=>({from:e[0],...e[1]})); if(arr.length<80) continue;
      const cl=arr.map(c=>c.c),op=arr.map(c=>c.o); const B=bb(cl,20,BBK),hist=macdHistArr(cl);
      for(let i=20;i<arr.length-2;i++){ if(B.U[i]==null)continue; let dir=null;
        if(cl[i]>B.U[i])dir='HIGHER'; else if(cl[i]<B.L[i])dir='LOWER'; if(!dir)continue;
        if(cl[i+1]===cl[i])continue; const win=((dir==='HIGHER')===(cl[i+1]>cl[i]))?1:0;
        const dist=dir==='HIGHER'?(cl[i]-B.U[i])/B.U[i]:(B.L[i]-cl[i])/B.L[i];
        const width=(B.U[i]-B.L[i])/B.m[i]; const body=Math.abs(cl[i]-op[i])/cl[i];
        const macdAgree=hist[i]!=null?((dir==='HIGHER')===(hist[i]>0)?1:0):0.5;
        let atr=0; for(let k=i-13;k<=i;k++) atr+=Math.abs(cl[k]-cl[k-1]); atr/=14;
        dst.push({win,dir,dist,width,body,macdAgree,vol:atr/cl[i],asset:id,hour:new Date(arr[i].from*1000).getUTCHours()});
      }
    }
  }
  console.log(`\n=== BB BREAKOUT MINE · IS ${IS.length} / OOS ${OOS.length} signals · breakeven ${BE.toFixed(2)}% ===`);
  console.log(`overall: IS ${wrOf(IS).pct.toFixed(1)}±${wrOf(IS).ci.toFixed(1)}  OOS ${wrOf(OOS).pct.toFixed(1)}±${wrOf(OOS).ci.toFixed(1)}\n`);
  let edge=false;
  for(const [k,label] of [['dist','breakout magnitude'],['width','band width'],['body','candle body'],['vol','volatility']]){ const [t1,t2]=terc([...IS,...OOS],k);
    const bins=[['LOW',x=>x[k]<=t1],['MID',x=>x[k]>t1&&x[k]<=t2],['HIGH',x=>x[k]>t2]];
    console.log(`${label.padEnd(18)}: ${bins.map(([lab,f])=>{const a=wrOf(IS.filter(f)),b2=wrOf(OOS.filter(f));const c=(a.pct-a.ci>BE)&&(b2.pct-b2.ci>BE);if(c)edge=true;return `${lab} ${a.pct.toFixed(1)}/${b2.pct.toFixed(1)}${c?'★':''}`;}).join('  ')}`);
  }
  { const a=wrOf(IS.filter(x=>x.macdAgree===1)),b2=wrOf(OOS.filter(x=>x.macdAgree===1)); const c=(a.pct-a.ci>BE)&&(b2.pct-b2.ci>BE); if(c)edge=true;
    console.log(`MACD-agreeing     : ${a.pct.toFixed(1)}/${b2.pct.toFixed(1)} (N ${a.N}/${b2.N})${c?'★':''}`); }
  // best 2-way combo: high dist + low width (strong breakout out of a squeeze)
  const [d1,d2]=terc([...IS,...OOS],'dist'),[w1,w2]=terc([...IS,...OOS],'width');
  const combo=x=>x.dist>d2 && x.width<=w1; const a=wrOf(IS.filter(combo)),b2=wrOf(OOS.filter(combo));
  const cc=(a.pct-a.ci>BE)&&(b2.pct-b2.ci>BE); if(cc)edge=true;
  console.log(`\nstrong breakout + squeeze (dist HIGH & width LOW): IS ${a.pct.toFixed(1)}±${a.ci.toFixed(1)}(${a.N}) / OOS ${b2.pct.toFixed(1)}±${b2.ci.toFixed(1)}(${b2.N})${cc?' ★EDGE':''}`);
  console.log(`\n${edge?'★ a conditioned BB-breakout bucket clears breakeven in both halves.':'No conditioned BB-breakout bucket clears breakeven both halves — the sliver stays ~50%, below the '+BE.toFixed(1)+'% bar.'}`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
