const fs = require('fs');
const { chromium } = require('playwright-core');
const NAME2ID = {XAUUSD:1857,FR40:2045,AUS200:2048,'USD/ARS':2186,'USD/DOP':2188,'USD/COP':2299,'USD/MYR':2432,'USD/VND':2434,OpenAI:2452};
const N=20;
const log = fs.readFileSync('logs/autotrader.log','utf8').split('\n');
const sigRe = /SIGNAL \[bb-breakout\] (\S+) (HIGHER|LOWER) payout=\d+% close=([\d.]+) MA10=[\d.]+ MA20=([\d.]+) MA60=[\d.]+ stake=\$([\d.]+)/;
const sigs = [];
for (const ln of log){ const m=ln.match(sigRe); if(m) sigs.push({asset:m[1],dir:m[2],close:+m[3],ma20:+m[4],stake:+m[5]}); }
const repDir='logs/reports';
const files = fs.readdirSync(repDir).filter(f=>f.startsWith('session-2026-06-2')&&f.endsWith('.json')).sort();
const tr=[];
for (const f of files){ let r; try{r=JSON.parse(fs.readFileSync(repDir+'/'+f,'utf8'));}catch{continue;} if(!r.ladder)continue;
  const lab = f.slice(8,24)+' '+r.mode+' $'+(r.startBalance||0).toFixed(0)+'->$'+(r.endBalance||0).toFixed(0)+' '+String(r.reason||'').slice(0,22);
  for (const t of r.ladder){ if(t.kind==='WIN'||t.kind==='LOSS'){ tr.push({sess:lab, asset:t.asset, dir:t.dir, stake:+t.stake, kind:t.kind}); } }
}
const used=new Set();
for (const L of tr){ let best=-1,bd=1e9;
  for (let i=0;i<sigs.length;i++){ const s=sigs[i]; if(used.has(i))continue; if(s.asset!==L.asset||s.dir!==L.dir)continue; const d=Math.abs(s.stake-L.stake); if(d<bd){bd=d;best=i;} }
  if(best>=0 && bd<0.05){ used.add(best); L.close=sigs[best].close; L.ma20=sigs[best].ma20; } }
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout:60000 });
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const got={}; const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)){const id=reqMap[p.request_id]; if(id==null)return; if(!got[id])got[id]=new Map(); for(const c of p.msg.candles) if(c.to-c.from===60) got[id].set(c.from,{o:c.open,c:c.close});}});
  await page.evaluate(()=>{if(!window.__btHooked){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__btsock=this;}catch(e){}return O.call(this,d);};window.__btHooked=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__btsock&&window.__btsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const ids=[...new Set(tr.filter(L=>L.ma20).map(L=>NAME2ID[L.asset]).filter(Boolean))]; let rn=0;
  for(let blk=0;blk<3;blk++){const to=Math.floor(Date.now()/1000)-blk*36000;
    for(const id of ids){const rid='x'+id+'-'+(++rn); reqMap[rid]=id;
      await page.evaluate(o=>{const s=window.__btsock; if(s&&s.readyState===1)s.send(JSON.stringify(o));},{name:'sendMessage',request_id:rid,msg:{name:'get-candles',version:'2.0',body:{active_id:id,size:60,to,count:600,only_closed:true}}});
      await new Promise(r=>setTimeout(r,90)); } }
  await new Promise(r=>setTimeout(r,8000));
  const stats=(M,t)=>{const cl=[];for(let k=0;k<N;k++){const cd=M.get(t-k*60);if(!cd)return null;cl.push(cd.c);}const mean=cl.reduce((a,b)=>a+b,0)/N;if(mean<=0)return null;let v=0;for(const x of cl)v+=(x-mean)**2;return{mean,sd:Math.sqrt(v/N)};};
  const Kof=(L)=>{const id=NAME2ID[L.asset];const M=got[id];if(!M||L.ma20==null)return null;let bt=null,be=1e9;for(const[t]of M){const s=stats(M,t);if(!s)continue;const e=Math.abs(s.mean-L.ma20);if(e<be){be=e;bt=t;}}const s=stats(M,bt);if(!s||s.sd<=0||be>Math.abs(L.ma20)*0.01)return null;return Math.abs(L.close-s.mean)/s.sd;};
  let cur=null,gi=0; const wK=[],lK=[];
  for(const L of tr){ if(L.sess!==cur){cur=L.sess; console.log('\n— '+cur+' —');}
    const K=L.ma20!=null?Kof(L):null; if(K!=null){(L.kind==='WIN'?wK:lK).push(K);}
    const ico=L.kind==='WIN'?'🟢':'🔴';
    console.log('  '+String(++gi).padStart(3)+'  '+ico+' '+L.asset.padEnd(8)+' '+L.dir.padEnd(6)+' $'+String(L.stake).padEnd(7)+' K='+(K!=null?K.toFixed(2)+'σ':'(no match)'));
  }
  const dist=(a)=>{a.sort((x,y)=>x-y);return a.length?('med '+a[Math.floor(a.length/2)].toFixed(2)+'σ · <1.5:'+a.filter(k=>k<1.5).length+' [1.5,2):'+a.filter(k=>k>=1.5&&k<2).length+' [2,2.5):'+a.filter(k=>k>=2&&k<2.5).length+' >=2.5:'+a.filter(k=>k>=2.5).length):'-';};
  const avg=(a)=>a.length?(a.reduce((x,y)=>x+y,0)/a.length).toFixed(2):'-';
  console.log('\n=== WINS ('+wK.length+'): avg '+avg(wK)+'σ · '+dist(wK));
  console.log('=== LOSSES ('+lK.length+'): avg '+avg(lK)+'σ · '+dist(lK)+'\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
