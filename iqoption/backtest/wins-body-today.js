const fs = require('fs');
const { chromium } = require('playwright-core');
const ROOT='D:/portable/repo/zgb-opti/iqoption';
const NAME2ID = {XAUUSD:1857,FR40:2045,AUS200:2048,'USD/ARS':2186,'USD/DOP':2188,'USD/COP':2299,'USD/MYR':2432,'USD/VND':2434,OpenAI:2452,'EUR/GBP':77,'EUR/JPY':79,'GBP/JPY':84,'USD/JPY':85,'USD/CHF':78,'USD/HKD':1382,Anthropic:2451,'USD/TRY':2124};
const N=20;
const log = fs.readFileSync(ROOT+'/logs/autotrader.log','utf8').split('\n');
const sigRe = /SIGNAL \[bb-breakout\] (\S+) (HIGHER|LOWER) payout=\d+% close=([\d.]+)(?: K=[\d.]+σ)?(?: body=[\d.]+)? MA10=[\d.]+ MA20=([\d.]+) MA60=[\d.]+ stake=\$([\d.]+)/;
const sigs=[]; for(const ln of log){const m=ln.match(sigRe); if(m) sigs.push({asset:m[1],dir:m[2],close:+m[3],ma20:+m[4],stake:+m[5]});}
const repDir=ROOT+'/logs/reports';
const files=fs.readdirSync(repDir).filter(f=>f.startsWith('session-2026-06-2')&&f.endsWith('.json')).sort();
const wins=[];
for(const f of files){let r;try{r=JSON.parse(fs.readFileSync(repDir+'/'+f,'utf8'));}catch{continue;} if(!r.ladder)continue;
  const lab=f.slice(8,16)+' '+r.mode;
  for(const t of r.ladder) if(t.kind==='WIN') wins.push({sess:lab,asset:t.asset,dir:t.dir,stake:+t.stake});}
const used=new Set();
for(const W of wins){let best=-1,bd=1e9; for(let i=0;i<sigs.length;i++){const s=sigs[i]; if(used.has(i))continue; if(s.asset!==W.asset||s.dir!==W.dir)continue; const d=Math.abs(s.stake-W.stake); if(d<bd){bd=d;best=i;}} if(best>=0&&bd<0.05){used.add(best);W.close=sigs[best].close;W.ma20=sigs[best].ma20;}}
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:90000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__b){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__bsock=this;}catch(e){}return O.call(this,d);};window.__b=true;}}).catch(()=>{});
  for(let i=0;i<60;i++){const ok=await page.evaluate(()=>!!(window.__bsock&&window.__bsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(wins.filter(w=>w.ma20).map(w=>NAME2ID[w.asset]).filter(Boolean))]; let rn=0;
  for(let blk=0;blk<4;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of ids){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__bsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,80));}}
  await new Promise(r=>setTimeout(r,9000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  let cur=null,gi=0; const clean=[];
  for(const W of wins){ if(W.sess!==cur){cur=W.sess; console.log('\n— '+cur+' —');}
    let br=null,art=false;
    if(W.ma20!=null){const id=NAME2ID[W.asset];const M=got[id];
      if(M){let bt=null,be=1e9;for(const[t]of M){const s=stats(M,t);if(!s)continue;const e=Math.abs(s.mean-W.ma20);if(e<be){be=e;bt=t;}}
        const sig=M.get(bt),prev=M.get(bt-60);
        if(sig&&prev){const b1=Math.abs(sig.c-sig.o),b2=Math.abs(prev.c-prev.o); br=b2>0?b1/b2:99; art=(br>=10);}}}
    if(br!=null&&!art)clean.push(br);
    console.log('  '+String(++gi).padStart(3)+'  '+W.asset.padEnd(8)+' '+W.dir.padEnd(6)+' $'+String(W.stake).padEnd(7)+' body='+(br!=null?br.toFixed(2)+'x'+(art?' ⚠doji-prior(ignore)':''):'(no match)'));
  }
  clean.sort((a,b)=>a-b);
  const med=clean.length?clean[Math.floor(clean.length/2)]:null;
  console.log('\n=== '+gi+' wins · clean body ratios (excl doji-prior >=10x): n='+clean.length+' · median '+(med?med.toFixed(2)+'x':'-')+' · <1.5:'+clean.filter(x=>x<1.5).length+' [1.5,3):'+clean.filter(x=>x>=1.5&&x<3).length+' [3,10):'+clean.filter(x=>x>=3&&x<10).length+' ===\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
