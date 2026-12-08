// Deterministic test of the recovery re-target selection (mirrors src/autotrader.js exactly).
const ASSETS={1:'LOCKED',2:'GOOD',3:'STALEQ',4:'DEADTIME'};
const PAYOUT_MIN=0.87, HARD_STALE_MS=5000, PAPER=false, serverMs=1000000;
const instrumentExpirySec = p => p.exp;
const st = {
  1:{price:{exp:serverMs/1000+10}, payout:0.88, priceAt:serverMs},        // locked: expiry headroom 10s (<35) -> untradeable
  2:{price:{exp:serverMs/1000+61}, payout:0.88, priceAt:serverMs},        // good: headroom 61, fresh quote -> tradeable
  3:{price:{exp:serverMs/1000+61}, payout:0.88, priceAt:serverMs-9000},   // stale quote 9s old -> must be skipped
  4:{price:{exp:serverMs/1000+30}, payout:0.88, priceAt:serverMs},        // deadtime headroom 30 (<35) -> must be skipped
};
const sessionDisabled=new Set(), recovAsset=1, recovNextDir='HIGHER';
const recoverable = (xid) => { const xs=st[xid]; if(!xs||!xs.price||sessionDisabled.has(xid)) return false;
  const xe=instrumentExpirySec(xs.price); return xs.payout>=PAYOUT_MIN && xe>0 && (xe-serverMs/1000)>35 && (PAPER||(xs.priceAt!=null&&(serverMs-xs.priceAt)<=HARD_STALE_MS)); };
let rid = recoverable(recovAsset)?recovAsset:null;
if(rid==null){ for(const xid in st) if(recoverable(xid)&&(rid==null||st[xid].payout>st[rid].payout)) rid=xid; }
console.log('locked(1) tradeable? ', recoverable(1), '(expect false)');
console.log('good(2)   tradeable? ', recoverable(2), '(expect true)');
console.log('staleQ(3) tradeable? ', recoverable(3), '(expect false)');
console.log('deadtime(4)tradeable?', recoverable(4), '(expect false)');
console.log('--> re-targets recovery onto:', rid, ASSETS[rid], '(expect 2 GOOD)');
console.log(rid==2 ? 'PASS' : 'FAIL');
