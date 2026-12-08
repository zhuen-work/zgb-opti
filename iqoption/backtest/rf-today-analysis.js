// RUN-FOLLOW day-1 live trade review — 2026-07-08 (goal session: study today's colour-flow W/L, plan improvements)
// Sources: logs/prev-candle-log.jsonl (authoritative per-trade results, ts>=04:29 UTC = RF session)
//          logs/autotrader.log (SIGNAL lines: payout/stake/close; [run-follow] vlog lines: boundary delay + breadth)
const fs = require('fs'), path = require('path');
const L = path.join(__dirname, '..', 'logs');
const trades = fs.readFileSync(path.join(L,'prev-candle-log.jsonl'),'utf8').trim().split('\n')
  .map(l=>{try{return JSON.parse(l)}catch{return null}}).filter(Boolean)
  .filter(x=>x.ts>='2026-07-08T04:29');
const log = fs.readFileSync(path.join(L,'autotrader.log'),'utf8').split('\n');

const pct=(w,n)=>n?(100*w/n).toFixed(1)+'%':'-';
const ci=n=>n?(196*Math.sqrt(.25/n)).toFixed(1):'-';
const agg=(arr,key)=>{const m={};for(const t of arr){const k=key(t);(m[k]=m[k]||[0,0])[1]++;if(t.result==='WIN')m[k][0]++;}return m;};
const show=(title,m,minN=1)=>{console.log('--- '+title+' ---');
  Object.entries(m).map(([k,[w,n]])=>({k,w,n,p:100*w/n})).filter(x=>x.n>=minN).sort((a,b)=>b.p-a.p)
    .forEach(x=>console.log('  '+x.k.padEnd(16)+pct(x.w,x.n).padStart(6)+' ±'+ci(x.n)+'  ('+x.w+'/'+x.n+')'));console.log('');};

const W=trades.filter(t=>t.result==='WIN').length, N=trades.filter(t=>t.result!=='EQUAL').length;
console.log(`\n===== RUN-FOLLOW LIVE DAY 1 · ${trades.length} trades (${trades[0].ts.slice(11,16)}–${trades[trades.length-1].ts.slice(11,16)} UTC) =====`);
console.log(`overall: ${pct(W,N)} ±${ci(N)} (${W}W/${N-W}L)  ·  net pnl $${trades.reduce((s,t)=>s+(t.pnl||0),0).toFixed(2)}\n`);

show('by direction', agg(trades,t=>t.dir));
show('by asset', agg(trades,t=>t.asset));
show('by ladder rung (streak at entry)', agg(trades,t=>'rung '+t.streak));
show('by hour (UTC)', agg(trades,t=>t.ts.slice(11,13)+'h'));

// result clustering: P(win | prev result) — consecutive-trade dependence
{ let ww=0,wn=0,lw=0,ln=0;
  for(let i=1;i<trades.length;i++){ const p=trades[i-1].result,c=trades[i].result;
    if(p==='WIN'){wn++; if(c==='WIN')ww++;} else if(p==='LOSS'){ln++; if(c==='WIN')lw++;} }
  console.log('--- clustering ---');
  console.log(`  P(WIN | prev WIN):  ${pct(ww,wn)} (${ww}/${wn})`);
  console.log(`  P(WIN | prev LOSS): ${pct(lw,ln)} (${lw}/${ln})\n`); }

// gap between consecutive trades (seconds) vs result of the later trade
show('by gap since previous trade', agg(trades.slice(1).map((t,i)=>({...t,gap:(Date.parse(t.ts)-Date.parse(trades[i].ts))/1000})),
  t=>t.gap<90?'<90s (back-to-back)':t.gap<300?'90-300s':'>300s'));

// join with SIGNAL lines: payout + breadth (how many assets fired at that boundary)
const sigs=[]; let curBoundary=[];
for(const ln of log){
  const m=ln.match(/^\[run-follow\] (\S+) (HIGHER|LOWER) · \d+ consecutive (GREEN|RED)[^+]+\+([\d.]+)s/);
  if(m){ if(curBoundary.length && Math.abs(parseFloat(m[4])-curBoundary[0].bd)>2.5) curBoundary=[]; curBoundary.push({asset:m[1],bd:parseFloat(m[4])}); }
  const s=ln.match(/^SIGNAL \[run-follow\] (\S+) (HIGHER|LOWER) payout=(\d+)% close=([\d.]+)\s+stake=\$([\d.]+)/);
  if(s){ sigs.push({asset:s[1],dir:s[2],pay:+s[3],stake:+s[5],breadth:curBoundary.length||1}); curBoundary=[]; }
}
console.log(`SIGNAL lines parsed: ${sigs.length} (trades logged: ${trades.length}) — joining by order+asset`);
// order-join: walk both lists; match when asset+dir agree
let si=0; const joined=[];
for(const t of trades){ while(si<sigs.length && !(sigs[si].asset===t.asset && sigs[si].dir===t.dir && Math.abs(sigs[si].stake-t.stake)<0.02)) si++;
  if(si<sigs.length){ joined.push({...t,pay:sigs[si].pay,breadth:sigs[si].breadth}); si++; } }
console.log(`joined: ${joined.length}\n`);
if(joined.length>=20){
  show('by payout', agg(joined,t=>t.pay+'%'));
  show('by signal breadth (assets 3-running at same boundary)', agg(joined,t=>t.breadth===1?'1 (solo)':t.breadth===2?'2':t.breadth<=4?'3-4':'5+'));
}

// full trade dump for eyeballing
console.log('--- full trade list ---');
trades.forEach(t=>console.log(`  ${t.ts.slice(11,19)} ${t.asset.padEnd(14)} ${t.dir.padEnd(6)} ${t.result.padEnd(4)} rung${t.streak} $${String(t.stake).padEnd(6)} pnl ${t.pnl>=0?'+':''}${t.pnl}`));
