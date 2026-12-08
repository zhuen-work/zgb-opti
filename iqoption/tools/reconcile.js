// Read-only: report the practice balance + recent digital-option history (authoritative P&L source).
const { chromium } = require('playwright-core');
const BAL_ID = 582558650;
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const client = await page.context().newCDPSession(page); await client.send('Network.enable');
  let bal=null; const hist=[];
  client.on('Network.webSocketFrameReceived', e => {
    const pl=e.response&&e.response.payloadData; if (typeof pl!=='string') return; let p; try{p=JSON.parse(pl);}catch{return;}
    if (p.name==='balances' && Array.isArray(p.msg)) { for (const x of p.msg) if (x.id===BAL_ID) bal=Number(x.amount); }
    if (/balance/i.test(p.name||'')) { const s=o=>{ if(!o||typeof o!=='object')return; if((o.id===BAL_ID||o.balance_id===BAL_ID)&&o.amount!=null) bal=Number(o.amount); for(const k in o) if(typeof o[k]==='object') s(o[k]); }; s(p.msg); }
    if (p.name==='history-positions' && p.msg && Array.isArray(p.msg.positions)) {
      for (const pos of p.msg.positions) { const r=pos.raw_event&&pos.raw_event.digital_options_position_changed1; if (r&&r.user_balance_id===BAL_ID) hist.push({u:r.instrument_underlying,buy:Number(r.buy_amount),eff:Number(r.close_effect_amount||0),at:r.close_at}); }
    }
  });
  await page.evaluate(()=>{ if(!window.__iqHooked){ const O=WebSocket.prototype.send; WebSocket.prototype.send=function(d){ try{ if(/iqoption|quadcode|echo/i.test(this.url||'')) window.__iqsock=this; }catch(e){} return O.call(this,d);}; window.__iqHooked=true; } });
  for (let i=0;i<15 && !(await page.evaluate(()=>!!(window.__iqsock&&window.__iqsock.readyState===1)));i++) await new Promise(r=>setTimeout(r,1000));
  await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'getbal', msg:{ name:'get-balances', version:'1.0', body:{} } });
  await new Promise(r=>setTimeout(r,8000));
  console.log('PRACTICE BALANCE (id '+BAL_ID+'): '+(bal!=null?('$'+bal.toFixed(2)):'NOT CAPTURED'));
  console.log('recent digital-option history rows: '+hist.length);
  hist.sort((a,b)=>(b.at||0)-(a.at||0)).slice(0,15).forEach(h=>{ const t=h.at?new Date(h.at).toLocaleTimeString('en-GB',{timeZone:'Asia/Kuala_Lumpur',hour12:false}):'?'; console.log('  '+t+' '+(h.u||'?').padEnd(10)+' buy=$'+h.buy.toFixed(2)+' eff=$'+h.eff.toFixed(2)+' pnl='+((h.eff-h.buy)>=0?'+':'')+'$'+(h.eff-h.buy).toFixed(2)); });
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
