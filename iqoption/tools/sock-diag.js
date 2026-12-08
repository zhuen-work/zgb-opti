// One-shot diagnostic: inspect __iqsock state + re-inject hook + force a send to refresh it.
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { console.log('no traderoom page'); process.exit(1); }

  const before = await page.evaluate(() => {
    const s = window.__iqsock;
    return {
      hookInstalled: !!window.__iqHooked,
      sockExists: !!s,
      sockUrl: s?.url || null,
      sockReadyState: s?.readyState ?? null,
      sockReadyStateName: s ? ['CONNECTING','OPEN','CLOSING','CLOSED'][s.readyState] : null,
      allWsCount: (() => {
        // count actually-open sockets the prototype hook should have seen
        // (we don't have a list; just return reasonable diagnostics)
        return 'no enumeration available';
      })(),
    };
  });
  console.log('BEFORE intervention:', JSON.stringify(before, null, 2));

  // Re-inject the hook idempotently — and ALSO refresh from any currently-OPEN ws
  // We can't enumerate WebSockets globally, but we can patch the prototype again
  // (no-op if already hooked) and trigger a benign send.
  await page.evaluate(() => {
    if (!window.__iqHooked) {
      const O = WebSocket.prototype.send;
      WebSocket.prototype.send = function(d) {
        try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__iqsock = this; } catch (e) {}
        return O.call(this, d);
      };
      window.__iqHooked = true;
    }
  });

  // Force a benign send: query balances. This triggers WebSocket.send -> hook -> refreshes __iqsock.
  // If the current __iqsock is dead/null, we can't send anything. We'd need the SPA to send something.
  // Try clicking or interacting to nudge the app to send.
  const trySend = await page.evaluate(() => {
    const s = window.__iqsock;
    if (s && s.readyState === 1) {
      try {
        s.send(JSON.stringify({ name: 'sendMessage', request_id: 'diag_' + Date.now(), msg: { name: 'get-balances', version: '1.0', body: {} } }));
        return 'SENT_OK';
      } catch (e) { return 'SEND_ERR: ' + e.message; }
    }
    return 'NO_OPEN_SOCK';
  });
  console.log('trySend:', trySend);

  // Wait a bit, then re-inspect
  await new Promise(r => setTimeout(r, 1500));
  const after = await page.evaluate(() => {
    const s = window.__iqsock;
    return {
      sockExists: !!s,
      sockUrl: s?.url || null,
      sockReadyState: s?.readyState ?? null,
      sockReadyStateName: s ? ['CONNECTING','OPEN','CLOSING','CLOSED'][s.readyState] : null,
    };
  });
  console.log('AFTER intervention:', JSON.stringify(after, null, 2));

  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
