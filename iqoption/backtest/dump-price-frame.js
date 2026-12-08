// Dump one raw digital-option-client-price-generated frame to find the payout/profit field.
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:60000});
  const pages=b.contexts().flatMap(c=>c.pages()); const page=pages.find(p=>/traderoom/i.test(p.url()))||pages[0];
  const client=await page.context().newCDPSession(page); await client.send('Network.enable');
  let dumped=0;
  client.on('Network.webSocketFrameReceived', e=>{const pl=e.response&&e.response.payloadData; if(typeof pl!=='string')return; let p; try{p=JSON.parse(pl);}catch{return;}
    if(p.name==='digital-option-client-price-generated' && p.msg && dumped<2){ dumped++;
      const m=p.msg; console.log('\n=== asset_id='+m.asset_id+' keys: '+Object.keys(m).join(',')+' ===');
      if(Array.isArray(m.prices)){ console.log('  prices.length='+m.prices.length+'  price[0] keys: '+Object.keys(m.prices[0]||{}).join(','));
        // find the ATM (strike closest to spot) and print its full content
        const mid=m.prices[Math.floor(m.prices.length/2)];
        console.log('  mid price obj: '+JSON.stringify(mid).slice(0,600)); }
      else console.log('  full msg slice: '+JSON.stringify(m).slice(0,600));
      if(dumped>=2) process.exit(0);
    }
  });
  await new Promise(r=>setTimeout(r,25000));
  console.log('(timeout — no price frames seen; open panels may be paused)');
  process.exit(0);
})().catch(e=>{console.error('ERR',e.message);process.exit(1);});
