const fs = require('fs');
const { chromium } = require('playwright-core');
const NAME2ID = {XAUUSD:1857,FR40:2045,AUS200:2048,'USD/ARS':2186,'USD/DOP':2188,'USD/COP':2299,'USD/MYR':2432,'USD/VND':2434,OpenAI:2452};
const N=20, CAP=2.5;
const log = fs.readFileSync('logs/autotrader.log','utf8').split('\n');
const sigRe = /SIGNAL \[bb-breakout\] (\S+) (HIGHER|LOWER) payout=\d+% close=([\d.]+) MA10=[\d.]+ MA20=([\d.]+) MA60=[\d.]+ stake=\$([\d.]+)/;
const sigs = [];
for (const ln of log){ const m=ln.match(sigRe); if(m) sigs.push({asset:m[1],dir:m[2],close:+m[3],ma20:+m[4],stake:+m[5]}); }
const repDir='logs/reports';
const files = fs.readdirSync(repDir).filter(f=>f.startsWith('session-2026-06-2')&&f.endsWith('.json')).sort();
const tr=[];
for (const f of files){ let r; try{r=JSON.parse(fs.readFileSync(repDir+'/'+f,'utf8'));}catch{continue;} if(!r.ladder)continue;
  const lab = f.slice(8,24)+' '+r.mode+' $'+(r.startBalance||0).toFixed(0)+'->$'+(r.endBalance||0).toFixed(0);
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
  let cur=null,gi=0; let kW=0,kL=0,cW=0,cL=0,uW=0,uL=0;
  for(const L of tr){ if(L.sess!==cur){cur=L.sess; console.log('\n— '+cur+' —');}
    const K=L.ma20!=null?Kof(L):null;
    const cut = K!=null && K>=CAP;
    const win = L.kind==='WIN';
    if(K==null){ if(win)uW++;else uL++; } else if(cut){ if(win)cW++;else cL++; } else { if(win)kW++;else kL++; }
    const ico=win?'🟢':'🔴';
    const tag = K==null?'  K? (kept, unmeasurable)' : cut?('  ❌ CUT (K='+K.toFixed(2)+'σ)') : ('  ✅ K='+K.toFixed(2)+'σ');
    console.log('  '+String(++gi).padStart(3)+'  '+ico+' '+L.asset.padEnd(8)+' '+L.dir.padEnd(6)+' $'+String(L.stake).padEnd(7)+tag);
  }
  const wr=(w,l)=>w+l?(100*w/(w+l)).toFixed(1)+'%':'-';
  console.log('\n=== EXHAUST 2.5 FILTER (recomputed K; ≥3σ rows are micro-range artifacts, really <3σ) ===');
  console.log('  KEPT  (K<2.5):   '+kW+'W / '+kL+'L = '+wr(kW,kL)+'   ('+(kW+kL)+' trades)');
  console.log('  CUT   (K>=2.5):  '+cW+'W / '+cL+'L = '+wr(cW,cL)+'   ('+(cW+cL)+' removed)');
  console.log('  UNMEASURABLE:    '+uW+'W / '+uL+'L  (no candle match, kept by default)');
  console.log('  ---');
  console.log('  ACTUAL today:    '+(kW+cW+uW)+'W / '+(kL+cL+uL)+'L = '+wr(kW+cW+uW,kL+cL+uL));
  console.log('  KEPT+UNMEAS:     '+(kW+uW)+'W / '+(kL+uL)+'L = '+wr(kW+uW,kL+uL)+'  (what exhaust-2.5 would have traded)\n');
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
