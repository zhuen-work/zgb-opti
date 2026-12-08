// K(1.5,2.5] band + FADE pattern (L prior same-colour, signal opposite → enter trend dir) + no body + no run.
// Compares: fade alone, fade + K band. GGR→HIGHER. 9 assets. breakeven 53.2%. settle M.get(t+60).c vs M.get(t).c.
const { chromium } = require('playwright-core');
const ASSETS = {77:'EUR/GBP',79:'EUR/JPY',84:'GBP/JPY',1857:'XAUUSD',2045:'FR40',2048:'AUS200',2188:'USD/DOP',2299:'USD/COP',2432:'USD/MYR'};
const IDS=Object.keys(ASSETS).map(Number);
const N=20, KFLOOR=1.5, KEXH=2.5, BLOCKS=10;
(async()=>{
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:120000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__b){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__bsock=this;}catch(e){}return O.call(this,d);};window.__b=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__bsock&&window.__bsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  let rn=0;
  for(let blk=0;blk<BLOCKS;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of IDS){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__bsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,80));}}
  await new Promise(r=>setTimeout(r,9000));
  const col=cd=>cd.c>cd.o?'G':cd.c<cd.o?'R':'D';
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  let tMin=Infinity,tMax=-Infinity; for(const id of IDS){const M=got[id];if(!M)continue;for(const f of M.keys()){if(f<tMin)tMin=f;if(f>tMax)tMax=f;}}
  const days=((tMax-tMin)/86400).toFixed(1); const split=tMin+(tMax-tMin)*0.6;
  // L = prior same-colour count; band = require K(1.5,2.5] breakout in trend dir
  const test=(L,band)=>{const SIG=[];
    for(const id of IDS){const M=got[id];if(!M)continue;
      for(const t of [...M.keys()].sort((a,b)=>a-b)){
        const sig=M.get(t),nxt=M.get(t+60); if(!sig||!nxt||nxt.c===sig.c)continue;
        const sc=col(sig); if(sc==='D')continue;
        const trend=sc==='R'?'G':'R'; let ok=true;
        for(let k=1;k<=L;k++){const cd=M.get(t-k*60); if(!cd||col(cd)!==trend){ok=false;break;}}
        if(!ok)continue;
        const dir=trend==='G'?'HIGHER':'LOWER';
        if(band){const s=stats(M,t); if(!s||s.sd<=0)continue; const D=Math.abs(sig.c-s.mean)/s.sd;
          const beyond = dir==='HIGHER'?(sig.c>s.mean+KFLOOR*s.sd):(sig.c<s.mean-KFLOOR*s.sd);
          if(!beyond||D>KEXH)continue;}
        SIG.push({t,win:(dir==='HIGHER')===(nxt.c>sig.c)});
      }}
    return SIG;};
  const agg=arr=>{const w=a=>[a.filter(s=>s.win).length,a.length];return{is:w(arr.filter(s=>s.t<split)),oos:w(arr.filter(s=>s.t>=split)),all:w(arr)};};
  const pc=([w,n])=>n?(100*w/n).toFixed(1)+'%':'  -  ';
  const ci=([w,n])=>n?(1.96*Math.sqrt((w/n)*(1-w/n)/n)*100).toFixed(1):'0';
  console.log(`\n=== FADE + K-band · ${days}d · 9 assets · breakeven 53.2% ===\n`);
  console.log(`  config              IS WR (n)          OOS WR (n)         ALL WR (n)          sig/day`);
  const rows=[['2+1 fade, no band',2,false],['2+1 fade + K(1.5,2.5]',2,true],['3+1 fade + K(1.5,2.5]',3,true]];
  for(const [lab,L,band] of rows){const a=agg(test(L,band));
    console.log(`  ${lab.padEnd(20)} ${pc(a.is).padStart(6)} (${String(a.is[1]).padStart(4)})  ${pc(a.oos).padStart(6)} (${String(a.oos[1]).padStart(4)})  ${pc(a.all).padStart(6)}±${ci(a.all)} (${String(a.all[1]).padStart(4)})   ${(a.all[1]/(days||1)).toFixed(0)}`);}
  console.log('');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
