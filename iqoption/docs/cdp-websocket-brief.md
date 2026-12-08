# Brief: Driving & Sniffing a Canvas Trading Platform (IQ Option / Quadcode) via Chrome DevTools Protocol


**Date:** 2026-05-29
**Status:** Exploration / proof-of-concept (DEMO recommended; LIVE permitted with explicit user consent + full risk acknowledgment)
**Purpose:** Capture how we connected Playwright to a live, logged-in Chrome session over CDP, automated a canvas-rendered trade UI, learned its limits, and reverse-engineered the underlying WebSocket API — so this can be revisited without re-deriving it.


---


## 1. TL;DR


- IQ Option's web trade room is a **single WebGL `<canvas>`** rendered by the **Quadcode** engine. There are **no DOM buttons, no readable text** — the timer, profit %, balance, and win/lose result are all *pixels*.
- We drove it anyway with **Playwright connected over CDP** to a separate, logged-in Chrome, using **pixel-coordinate clicks** and **screenshot reads**. It works but is fragile.
- The robust path is **not browser automation** — it's talking directly to the platform's **WebSocket API** (`wss://ws.iqoption.com/echo/websocket`), where every value we couldn't read is clean JSON. Playwright is best used to *sniff and learn* that protocol; a standalone WS client would *run* it.
- ⚠️ Caveats: the WS API is **unofficial/reverse-engineered**, likely **violates ToS**, breaks on platform changes, and the demonstrated strategy (martingale on 1‑minute binaries) is **negative expected value**. Initial testing was on **demo**; live use is permitted only with the user's explicit per-session consent and full understanding that 5–6 consecutive losses wipe the account.


---


## 2. Why connecting to the *existing* Chrome didn't work directly


- **Chrome 148** (current). Since **Chrome 136 (early 2025)**, `--remote-debugging-port` is **silently ignored when Chrome runs on its default profile** (security hardening).
- Therefore you **cannot** attach Playwright to the user's normal, already-running Chrome.
- Workaround used: launch a **separate Chrome instance** with a **dedicated profile dir** + the debugging port. Log into IQ Option once; the session then persists across relaunches (no re-login needed).
- ⚠️ **Use a DURABLE profile path, not `C:\tmp`.** The original `C:\tmp\chrome-debug-profile` got wiped between sessions (temp dir), forcing a re-login. **2026-05-29 fix: profile now lives at `C:\Users\Zhu-En\chrome-iq-debug-profile`.** This is the recommended login method for the future: one-time manual login by the user into this profile, session persists, no credential handling in scripts. (The session token still expires eventually → occasional re-login, but not every session.)
- Alternative (not used): clone the real profile dir to a new path to carry over existing cookies. Rejected as more fragile (main Chrome locks the profile while running; large copy; IQ may invalidate sessions across device fingerprints).


---


## 3. Environment / setup (Windows)


```powershell
# Chrome location & version
#   C:\Program Files\Google\Chrome\Application\chrome.exe  (v148.0.7778.216)


# 1) Launch a separate, debuggable Chrome with a DURABLE persistent profile.
#    Point at the LOGIN url when logged out (see gotcha #7), or /traderoom once a session exists.
Start-Process "C:\Program Files\Google\Chrome\Application\chrome.exe" -ArgumentList `
  '--remote-debugging-port=9222', `
  '--user-data-dir=C:\Users\Zhu-En\chrome-iq-debug-profile', `
  '--no-first-run','--no-default-browser-check', `
  'https://login.iqoption.com/en/login?redirect_url=traderoom'

# Kill ONLY this debug instance later (never the user's main Chrome) by command-line match:
#   Get-CimInstance Win32_Process -Filter "Name='chrome.exe'" |
#     Where-Object { $_.CommandLine -like '*chrome-iq-debug-profile*' -or $_.CommandLine -like '*remote-debugging-port=9222*' } |
#     ForEach-Object { Stop-Process -Id $_.ProcessId -Force }


# 2) Confirm the CDP endpoint is live (use 127.0.0.1, NOT localhost — see gotcha #4)
Invoke-WebRequest -Uri 'http://127.0.0.1:9222/json/version' -UseBasicParsing
```


```bash
# 3) We only need playwright-core (NO browser download — we attach over CDP)
cd /c/tmp
echo '{"name":"cdp-connect","private":true}' > package.json
npm install playwright-core
```


Node scripts connect with:
```js
const { chromium } = require('playwright-core');
const browser = await chromium.connectOverCDP('http://127.0.0.1:9222');
const pages = browser.contexts().flatMap(c => c.pages());
const page  = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
// IMPORTANT: do NOT call browser.close() — over CDP it can close the user's Chrome.
// Just process.exit(0) to disconnect.
```


---


## 4. Gotchas / hard-won lessons


1. **Canvas, not DOM.** Probing all frames found `bodyTextLen: 0` and `canvas: 1`. No selectors, no text. Confirmed by footer "Powered by Quadcode". → Must use coordinate clicks + screenshots, or the WS API.
2. **Window resize breaks coordinate clicks.** Coordinates are tied to viewport size (`929×917`, dpr=1 in our runs; screenshot px mapped 1:1 to click px). When the window later resized to ~1920 wide, a click at the old `(863,376)` HIGHER coordinate landed on empty chart → trade silently did **not** place. *If staying with Playwright, lock the window size and/or re-locate the button each round.*
3. **Balance display lags.** After a win the canvas balance kept showing the pre-credit number for several seconds, which falsely looked like a loss. **Trading History and the green/red RESULT tag are the immediate truth**; the headline balance repaints late. (Don't drive martingale decisions off the headline balance.)
4. **`localhost` vs `127.0.0.1`.** `connectOverCDP('http://localhost:9222')` intermittently failed with `ECONNREFUSED ::1:9222` (IPv6). Use **`127.0.0.1`** explicitly.
5. **Working dir resets.** Each Bash call started in the repo dir, not `C:\tmp`; prefix with `cd /c/tmp &&` (scripts + `node_modules` live there).
6. **Clock sync was close but lucky.** Local clock matched the platform clock within ~1s, so wall‑clock timing worked. The *correct* source is the WS `timeSync` message (server time in ms).
7. **Logged-out `/traderoom` wedges CDP (2026-05-29).** Opening `https://iqoption.com/traderoom` with NO session boots the Quadcode SPA shell, which hangs the renderer — `connectOverCDP` connects the browser ws but then times out during target attach (even at 90s), and `/json/list` shows the page is unresponsive. **Fix: when logged out, launch directly to `https://login.iqoption.com/en/login?redirect_url=traderoom`** — the plain DOM login page is CDP-responsive (`bodyTextLen` ~1300, `canvasCount: 0`). Only navigate to `/traderoom` once a session cookie exists.


---


## 5. The two approaches


### A) Browser automation (Playwright over CDP) — what we did
- **Pros:** reuses the real logged-in session, no credential handling, mirrors exactly what the user sees, great for *learning* the platform.
- **Cons:** canvas → coordinate clicks + screenshot OCR-by-eye; fragile to resize/layout; can't read timer/profit/balance/result as data; timing is approximate.


### B) Direct WebSocket API client (the "CLI") — the better engineering path
- **Pros:** every value is structured JSON; exact expiry timestamps (true 3‑second precision); server clock via `timeSync`; deterministic order placement; reliable win/lose via position events; headless & fast.
- **Cons:** unofficial/reverse-engineered; ToS risk; breaks on protocol changes; needs credential/session handling.


> Note: Playwright is **primarily** a browser tool. It also has a standalone **HTTP** request client and can automate **Electron**/**Android**, but it **cannot** act as a raw **WebSocket client**. So for approach B you'd use a WS library (Python `websockets`/`websocket-client`, or the community `iqoptionapi` wrapper). Playwright's role in B is **reconnaissance only** (sniffing frames).


---


## 6. WebSocket protocol findings (from the read-only sniff)


**Endpoint:** `wss://ws.iqoption.com/echo/websocket` (ignore `wss://mc.yandex.ru/...` = analytics)


**Envelope formats:**
```jsonc
// server push / reply
{ "name": "positions", "request_id": "33", "msg": { ... }, "status": 2000 }
// client request (wrapped)
{ "name": "sendMessage", "request_id": "...",
  "msg": { "name": "<microservice.method>", "version": "2.0", "body": { ... } } }
// subscriptions
{ "name": "subscribeMessage", "msg": { "name": "<topic>", "version": "1.0" } }
```


**Auth handshake:**
```jsonc
SENT → { "name": "authenticate", "msg": { "ssid": "<SESSION_TOKEN>", "protocol": 3, ... } }
RECV ← { "name": "authenticated", "msg": true }
RECV ← { "name": "front", "msg": "ws03.ws.prod.sc-ams-1a.quadcode.tech" }
```


**Map of the data the canvas hid → the message that provides it:**


| Need | WS message | Key fields |
|------|-----------|------------|
| Exact option/candle expiry | `instruments` | `expiration` (epoch), `period` (e.g. 60) |
| Server clock (for timing) | `timeSync` | ms epoch, pushed continuously |
| Payout / pricing | `digital-option-client-price-generated` | strikes, call/put prices |
| Live balance | `marginal-balance`, `balances`, `subscription-balance-changed` | `cash`, `equity`, `currency`, balance ids/types |
| Open/closed positions, P/L (win/lose) | `positions`, `history-positions`, `orders` | `status`, `pnl_net` |
| Candle OHLC | `candle-generated`, `candles`, `first-candles` | `open/close/min/max`, `from`/`to` epochs |


**Order placement (inferred microservice):** `digital-option-client.open-option` via the `sendMessage` envelope (direction, amount, expiry, asset/instrument id).


**Multiple balances gotcha:** the feed showed several balances (a real one at `amount:0`, plus practice balances). The `$100` vs `$8,420` confusion during the session was almost certainly the UI switching to a *different balance* (a `marginal-balance` ≈ `$99.95`) separate from the digital-options practice balance (~$8,420). Always key off the **balance id/type**, not the headline number.


---


## 7. Key scripts (reproduce under `C:\tmp` with `playwright-core` installed)


### `cdp-view.js` — connect + screenshot
```js
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222');
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  console.log('URL:', page.url(), '| Title:', await page.title());
  await page.screenshot({ path: 'C:\\tmp\\traderoom.png' });
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
```


### `trade-exec.js` — timed coordinate click (the fragile bit)
```js
const { chromium } = require('playwright-core');
const HIGHER = { x: 863, y: 376 };   // canvas px of HIGHER button @ 929x917 viewport
const TARGET_SEC = 58;               // wall-clock second to click (candle closes at :00)
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222');
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  await page.bringToFront();
  const now = new Date();
  let delay = ((TARGET_SEC - now.getSeconds() + 60) % 60) * 1000 - now.getMilliseconds();
  if (delay < 800) delay += 60000;
  await sleep(delay);
  await page.mouse.click(HIGHER.x, HIGHER.y);   // ⚠ breaks if window was resized
  await sleep(1500);
  await page.screenshot({ path: 'C:\\tmp\\trade-result.png' });
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
```


### Canvas text input (set the invest amount) — pattern
```js
await page.mouse.click(850, 110);          // click invest field
await page.keyboard.press('Control+A');    // select existing value
await page.keyboard.type('742', { delay: 40 });
await page.keyboard.press('Enter');
// then screenshot to VERIFY — you cannot read the field value programmatically
```
(Click `(863,255)` first to dismiss a prior RESULT tag / hit the NEW OPTION button.)


### `ws-sniff.js` — protocol reconnaissance (read-only)
```js
const { chromium } = require('playwright-core');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const SENSITIVE = /ssid|token|session|password|auth|cookie/i;
const redact = o => Array.isArray(o) ? o.map(redact)
  : (o && typeof o === 'object')
    ? Object.fromEntries(Object.keys(o).map(k => [k, SENSITIVE.test(k) ? '«REDACTED»' : redact(o[k])]))
    : (typeof o === 'string' && o.length > 40 ? o.slice(0,40)+'…' : o);
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222');
  const pages = b.contexts().flatMap(c => c.pages());
  const page = pages.find(p => /traderoom/i.test(p.url())) || pages[0];
  const seen = new Map(), sockets = new Set();
  const handle = dir => f => {
    if (typeof f.payload !== 'string') return;
    let type = '(non-json)', parsed = null;
    try { parsed = JSON.parse(f.payload); type = parsed.name || parsed.microserviceName || Object.keys(parsed)[0]; } catch {}
    const key = dir+' '+type;
    if (!seen.has(key)) seen.set(key, { dir, type, count: 0,
      sample: parsed ? JSON.stringify(redact(parsed)).slice(0,260) : f.payload.slice(0,100) });
    seen.get(key).count++;
  };
  page.on('websocket', ws => { sockets.add(ws.url());
    ws.on('framesent', handle('SENT')); ws.on('framereceived', handle('RECV')); });
  await page.reload({ waitUntil: 'domcontentloaded' }).catch(()=>{});  // reload to catch handshake
  await sleep(13000);
  console.log([...sockets], '\n');
  for (const r of [...seen.values()].sort((a,b)=>b.count-a.count))
    console.log(`[${r.dir}] ${r.type} x${r.count}\n   ${r.sample}`);
  process.exit(0);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
```
> `page.on('websocket')` only catches sockets opened **after** attaching — that's why the script **reloads** the page to capture the handshake from the start.


---


## 8. Session results (demo, for reference)


| # | Dir | Stake | Result | Notes |
|---|-----|-------|--------|-------|
| 1 | HIGHER | $345 | ❌ Lose −$345 | |
| 2 | HIGHER | $742 | ✅ Win +$675.40 | 2.15× after loss |
| 3 | HIGHER | $345 | ✅ Win +$314.03 | reset after win (balance-lag scare here) |
| 4 | — | $345 armed | ⚠️ Did not place | window had resized → click missed HIGHER |


Rule tested: **win → reset to base ($345); lose → ×2.15 rounded up.** Escalation 345 → 742 → 1596 → 3432 → 7379 busts the ~$8.1k balance after ~4 straight losses.


---


## 9. If revisiting — recommended next steps


1. **Switch to the WS client approach** (approach B). Capture a fresh `authenticate`/`open-option` frame pair with `ws-sniff.js`, then drive `wss://ws.iqoption.com/echo/websocket` headless. Use `timeSync` for timing and `position`/`history-positions` events for results.
2. If staying on Playwright: **pin the viewport** (`--window-size`, and verify each round) and **re-derive the HIGHER coordinate** from a fresh screenshot before every click to survive resizes.
3. Treat it as a **learning/automation exercise only** — unofficial API, ToS risk, and the strategy is -EV. Keep it on **demo**.


---


Created by Zee
