// One-off: recompute ADX(14)/+DI/-DI at the PLTR fade candle (close ~108.567) with different warmups vs the bot's 100,
// to check whether the bot's ADX (26.8) is understated by a too-short warmup. Read-only.
const { chromium } = require('playwright-core');
const ID = 2313, P = 14, FADE_CLOSE = 108.567;
function wilderADX(highs,lows,closes,period){ const L=highs.length; if(L<2*period+1)return null;
  const TR=[],PDM=[],MDM=[];
  for(let i=1;i<L;i++){ const up=highs[i]-highs[i-1],down=lows[i-1]-lows[i];
    PDM.push((up>down&&up>0)?up:0); MDM.push((down>up&&down>0)?down:0);
    TR.push(Math.max(highs[i]-lows[i],Math.abs(highs[i]-closes[i-1]),Math.abs(lows[i]-closes[i-1]))); }
  if(TR.length<2*period)return null;
  let trS=0,pdmS=0,mdmS=0; for(let i=0;i<period;i++){trS+=TR[i];pdmS+=PDM[i];mdmS+=MDM[i];}
  const calc=()=>{const pDI=trS===0?0:100*pdmS/trS,mDI=trS===0?0:100*mdmS/trS,den=pDI+mDI;return{pDI,mDI,dx:den===0?0:100*Math.abs(pDI-mDI)/den};};
  const dx=[]; let cur=calc(); dx.push(cur.dx);
  for(let i=period;i<TR.length;i++){trS=trS-trS/period+TR[i];pdmS=pdmS-pdmS/period+PDM[i];mdmS=mdmS-mdmS/period+MDM[i];cur=calc();dx.push(cur.dx);}
  if(dx.length<period)return null; let adx=0; for(let i=0;i<period;i++)adx+=dx[i]; adx/=period;
  for(let i=period;i<dx.length;i++)adx=(adx*(period-1)+dx[i])/period;
  return {adx,plusDI:cur.pDI,minusDI:cur.mDI}; }
(async () => {
  const b=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  const M=new Map(); const reqMap={};
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;} if(p.name==='candles'&&p.msg&&Array.isArray(p.msg.candles)&&reqMap[p.request_id]){for(const c of p.msg.candles) if(c.to-c.from===60){const hi=c.max!=null?c.max:c.high, lo=c.min!=null?c.min:c.low; M.set(c.from,{o:c.open,c:c.close,hi,lo,from:c.from});}}});
  await page.evaluate(()=>{if(!window.__cp){const O=WebSocket.prototype.send;WebSocket.prototype.send=function(d){try{if(/iqoption|quadcode|echo/i.test(this.url||''))window.__cpsock=this;}catch(e){}return O.call(this,d);};window.__cp=true;}}).catch(()=>{});
  for(let i=0;i<40;i++){const ok=await page.evaluate(()=>!!(window.__cpsock&&window.__cpsock.readyState===1)); if(ok)break; await new Promise(r=>setTimeout(r,1000));}
  const send=o=>page.evaluate(x=>{const s=window.__cpsock; if(s&&s.readyState===1)s.send(JSON.stringify(x));},o);
  let rid=0;
  for(let blk=0;blk<3;blk++){const to=Math.floor(Date.now()/1000)-blk*36000; const r='x'+(++rid); reqMap[r]=1; await send({name:'sendMessage',request_id:r,msg:{name:'get-candles',version:'2.0',body:{active_id:ID,size:60,to,count:600,only_closed:true}}}); await new Promise(z=>setTimeout(z,200)); }
  await new Promise(r=>setTimeout(r,6000));
  const cs=[...M.values()].sort((a,b)=>a.from-b.from);
  // find the fade candle: closest close to FADE_CLOSE in the recent tail
  let idx=-1,best=1e9; for(let i=Math.max(0,cs.length-60);i<cs.length;i++){const d=Math.abs(cs[i].c-FADE_CLOSE); if(d<best){best=d;idx=i;}}
  if(idx<0){console.log('fade candle not found');process.exit(1);}
  const fade=cs[idx]; const at=new Date((fade.from)*1000).toISOString();
  console.log(`\nPLTR fade candle: close=${fade.c} (target ${FADE_CLOSE}) at ${at} · ${cs.length} candles loaded\n`);
  console.log(`  warmup   +DI     -DI     ADX     -DI>ADX?  (LOWER gate)`);
  for(const W of [100,150,200,300,500, idx+1]){
    const start=idx-W+1; if(start<0){console.log(`  ${String(W).padEnd(7)} (only ${idx+1} candles available)`); continue;}
    const seg=cs.slice(start, idx+1);
    const r=wilderADX(seg.map(x=>x.hi),seg.map(x=>x.lo),seg.map(x=>x.c),P);
    if(!r){console.log(`  ${String(W).padEnd(7)} (insufficient)`);continue;}
    const lbl = W===idx+1?`${W}(all)`:String(W);
    console.log(`  ${lbl.padEnd(7)} ${r.plusDI.toFixed(1).padStart(5)}  ${r.minusDI.toFixed(1).padStart(5)}  ${r.adx.toFixed(1).padStart(5)}    ${r.minusDI>r.adx?'YES (passes)':'NO (would reject)'}`);
  }
  console.log(`\n  Bot used warmup 100 → ADX 26.8, -DI 35.0 (passed). If longer warmup gives ADX > -DI, the 100-warmup understated ADX.\n`);
  process.exit(0);
})().catch(e=>{console.error('ERROR:',e.message);process.exit(1);});
