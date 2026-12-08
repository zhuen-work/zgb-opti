# iqoption

Tooling to drive and sniff the **IQ Option** (Quadcode) WebGL-canvas trade room via the **Chrome DevTools Protocol**, plus a multi-asset auto-trader (WS-injection order placement) and a backtest harness for the signal rule.

> ⚠️ **Disclaimer — read first**
> - **DEMO recommended; LIVE permitted only with explicit per-session consent + full risk acknowledgment.** Default `ACCOUNT=demo`. The brief in `docs/cdp-websocket-brief.md` is the source of truth for the policy.
> - Uses an **unofficial, reverse-engineered WebSocket API** (`wss://ws.iqoption.com/echo/websocket`). This likely **violates IQ Option's ToS** and can break on any platform change.
> - The signal strategy is **negative expected value** at the ~89–90% binary payout (breakeven win rate ≈ 52.9%). Backtests show the base rule at ~47.6%; the `fade+MACD` candidate is ~55% OOS on a thin sample — **not a proven edge**. **5–6 consecutive losses wipes the balance.** Treat as a learning / automation exercise.

---

## Prerequisites
- Node.js
- Google Chrome (tested on v148)
- `npm install` (installs `playwright-core` only — we attach over CDP, no bundled browser)

## One-time setup
1. Launch a **separate, debuggable Chrome** on a **durable profile**, then log into IQ Option once — the session persists across relaunches:
   ```powershell
   Start-Process "C:\Program Files\Google\Chrome\Application\chrome.exe" -ArgumentList `
     '--remote-debugging-port=9222', `
     '--user-data-dir=C:\Users\Zhu-En\chrome-iq-debug-profile', `
     '--no-first-run','--no-default-browser-check', `
     'https://login.iqoption.com/en/login?redirect_url=traderoom'
   ```
   (When logged out, open the **login** URL — the logged-out `/traderoom` SPA wedges CDP. See `docs/cdp-websocket-brief.md`, gotcha #7.)
2. Confirm CDP is up: `Invoke-WebRequest http://127.0.0.1:9222/json/version` (use `127.0.0.1`, not `localhost`).
3. Open charts for the assets you want to trade (the bot only receives WS feeds for charted assets).

## Layout
```
iqoption/
├── src/
│   ├── autotrader.js     # multi-asset martingale auto-trader (WS injection)
│   └── monitor.js        # standalone single-asset signal monitor
├── backtest/
│   ├── rule-variants.js  # baseline rule + filter variants (pooled win rates)
│   ├── ma-sweep.js       # MA-period / fade / extension sweep with train/test split
│   └── macd-sweep.js     # MACD-confirmation sweep with train/test split
├── tools/
│   ├── watchdog.js       # health watchdog — runs alongside autotrader, alerts on issues
│   ├── monitor-signals.js# read-only signal+feed-health monitor (no trades)
│   ├── reconcile.js      # read practice balance + recent digital-option history
│   ├── check-price.js    # per-asset price-feed freshness diagnostic
│   ├── check-feed.js     # per-asset candle-frame rate diagnostic
│   ├── keepalive.js      # (legacy) periodic chart-area click to nudge feeds
│   ├── sniff-subscribes.js# capture SENT subscribeMessage frames for protocol R&D
│   ├── ws-sniff.js / ws-candles.js  # protocol reconnaissance helpers
│   ├── capture-order.js / inject-test.js / watch-close.js  # order-format + injection proofs
│   └── cdp-view.js / cdp-shot.js / cdp-traderoom.js / clip-shot.js / click-higher.js
├── docs/
│   └── cdp-websocket-brief.md   # CDP setup, WS protocol map, gotchas
└── logs/                 # runtime output (gitignored)
    ├── autotrader.log    # bot's verbose log (rotated at >2 MB, keeps .1–.5)
    ├── asset-stats.json  # cumulative per-asset stats across sessions
    └── reports/
        └── session-<timestamp>.json   # per-session report (trades, peak, DD, perAsset, mode)
```

## Running

All scripts attach to the running debug Chrome on `127.0.0.1:9222` — start Chrome first.

- **Backtests** (read-only, no trading): `node backtest/macd-sweep.js`
- **Auto-trader**: `node src/autotrader.js`
  - Always confirm: account · martingale mode · entry rule — before launching.
- **Session controller** (recommended for AFK): `node tools/session-controller.js`
  - Wraps the autotrader and sends a Telegram inline-keyboard prompt (`🔄 Resume / 🛑 End`) when each session ends.
  - Tap a button on your phone to choose — controller relaunches autotrader with RESUME=1, OR kills debug-profile Chrome + exits.
  - Polls Telegram for the button press ONLY during the decision window (no constant polling during trading).
  - Env: `SESSION_ACTION_TIMEOUT_MS` (default 24h), `SESSION_DEFAULT_ON_TIMEOUT` (default `end` — safer than auto-resuming hours later).
- **Health watchdog** (run alongside the autotrader): `node tools/watchdog.js`
- **Read-only signal monitor** (compare live-vs-demo feed health): `node tools/monitor-signals.js`
- **Balance reconcile**: `node tools/reconcile.js`
- **Continuum view** (cumulative stats across all sessions, by account): `node tools/continuum.js`
- **Recent table** (last N session reports compact): `node tools/recent.js [N]`

Or via npm scripts: `npm run live` · `npm run live-resume` · `npm run demo` · `npm run dry` · `npm run watchdog` · `npm run continuum` · `npm run recent`.

### Env vars (`src/autotrader.js`)

| Var | Default | Effect |
|---|---|---|
| `ACCOUNT` | `demo` | `demo` (id 582558650) or `live` (id 582558649) |
| `MART_MODE` | `L6` | `L5` (5 levels, base 2.56%, MULT 2.15 → ladder sum 100.00% bal, recovers at ≥87% payout) or `L6` (6 levels, base 1.17%, MULT 2.1525 → ladder sum 99.96% bal, recovers at ≥86.77% per step). Both step base stake every $10 of balance. L6 ladder fixed 2026-05-31 (old 1.28%×2.15 had 108.82% sum → step 6 underfunded → no full recovery at any IQ Option payout). |
| `SESSION_MIN` | `0` (no cap) | Minutes to first-trade cap; bot then winds down to next win. **Default is now 0 (no cap)** — session runs until TARGET / KILL-SWITCH / INSUFFICIENT / DD-STOP / DANGER-RECOVERY. Set e.g. `45` to re-enable the legacy 45-min cap. Total session duration is always reported in the SESSION END Telegram message regardless. |
| `STOP_DD_PCT` | `0` | If >0, finish when balance drops this % below session peak (0 = disabled) |
| `MIN_ASSET_WINRATE` | `0` | If >0 (e.g. `0.55`), skip assets whose lifetime winrate (from `asset-stats.json`) is below this. **DANGER-ZONE-ONLY: only enforced when `lossStreak >= LOSS_STREAK_ALERT_AT` (default 3).** Trade liberally when safe; tighten to proven assets when one wrong move = wipe. Requires `MIN_ASSET_TRADES` samples first. |
| `MIN_ASSET_TRADES` | `10` | Min sample size before `MIN_ASSET_WINRATE` applies per asset |
| `DRY_RUN` | unset | `1` = detect signals but don't send orders |
| `RESUME` | unset | `1` = auto-resume `lossStreak` + `stake` from last `[hb]` heartbeat in `autotrader.log`. **Wins always reset to 0 regardless.** |
| `LOSS_STREAK_INIT` / `STAKE_INIT` | `0`/auto | Manual resume of martingale streak (use `RESUME=1` instead for auto). `WINS_INIT` is removed — wins always 0 per session. |
| `STALE_DISABLE_THRESHOLD` | `5` | Drop an asset from rotation for the rest of the session after this many consecutive `fresh=false` skips. Avoids dead-air when one chart's feed throttles. |
| `LOSS_STREAK_ALERT_AT` | `MAX_LOSS_STREAK - 2` (L5→`3`, L6→`4`) | Push a `🚨 DANGER` Telegram alert when loss-streak first reaches this level. Mode-aware: 2 losses away from KILL-SWITCH. Also gates `DANGER_RECOVERY_STOP` and `MIN_ASSET_WINRATE` danger-zone-only filter. |
| `DANGER_RECOVERY_STOP` | `1` (on) | Auto-end the session on any WIN that clears a danger-zone loss-streak (`prevLossStreak >= LOSS_STREAK_ALERT_AT`). Locks in the recovery payout instead of risking re-entry to the danger zone. Set `0` to keep trading toward the 5-win target. |
| `SESSION_END_GUARD` | `1` (on) | Block non-hard session ends (TARGET / cap / DANGER-RECOVERY) when `bal < startBalance`. Bot stays in recovery mode, looping through trades until a WIN brings balance back above start. Hard exits (KILL-SWITCH / INSUFFICIENT / DD-STOP) always override. Set `0` to disable. |
| `RECOVERY_MAX_MS` | `5400000` (90 min) | Safety ceiling on `SESSION_END_GUARD` recovery loop — forces session end (despite deficit) after this much elapsed time since first trade. Prevents stuck-recovery-forever. |
| `RECOVERY_MAX_TRADES` | `20` | Safety ceiling on `SESSION_END_GUARD` recovery loop — forces session end after this many trades. Whichever ceiling (time or trades) hits first wins. |
| `KEEPALIVE_AUTO_ARM` | unset | `1` = autotrader spawns `tools/keepalive.js` automatically on the first auto-disabled asset. **Verify keepalive spots in PROBE mode first.** |
| `RESUB_ON_RESOLVE` | `1` (on) | After every trade resolution, unsubscribe + resubscribe the just-traded asset's price feed to flush any throttled buffer. Set `0` to disable. Protocol verified 2026-05-30: matches the "+ new option" UI click frame. |
| `RESUB_CYCLE_MS` | `60000` (60s) | Periodic anti-throttle: every N ms, un/re-sub ALL active assets' price feeds. **Replaces `tools/keepalive.js` as the primary anti-throttle path** — pure WS, no DOM coords. Set `0` to disable. Skips assets in `sessionDisabled`. Also gated by `RESUB_ON_RESOLVE` (`=0` disables both). |
| `FCB_BODYA_MIN` | `0` (off) | SOLID gate (2026-07-04): FCB breakout candle body must be ≥ this × ATR(14). `1.0` in the SOLID preset. Frequency-shaper: ~3.5× fewer signals; kill@6 events scale down with it (backtest/solid-final.js). |
| `FCB_RUN_MAX` | `0` (off) | SOLID gate (2026-07-04): same-colour candle run ending at the breakout candle (incl. it) must be ≤ N. `2` in the SOLID preset. Skips exhausted runs. |
| `ENTRY_PUSH` | unset (off) | `1` = push a 📲 ENTRY Telegram message when a trade is taken. **Default OFF since 2026-07-04** (results-only policy: the WIN/LOSS push already carries asset/dir/stake/streak/bal). |
| `FCB_ML` | auto (`1` for fcb-wick) | ML meta-gate (2026-07-05, `src/ml-scorer.js`): online-learning logistic over 26 market-condition features scored on every gated wick-break signal. Skips low-conviction scores (below adaptive `ML_KEEP` quantile) + cold assets (rolling labeled WR<45%, n≥15/40). Self-labels EVERY signal from the feed ~2 candles later (learns ~600+/day, taken or skipped). REVERSAL (follow→flip, TG tag `RV` vs `BO`) is evidence-gated: arms only while the rolling shadow flip WR >53% over 300 flip-band (p<0.42) signals — backtest says flipping loses at every conviction band, so it defaults to continuation. State: `logs/ml-state.json` (seed: `backtest/ml-seed.py`). Honest: OOS AUC ~0.50; validated value = kill reduction via selective frequency (replay 48→24 kills at keep 40%). `0` = off. |
| `ML_KEEP` | `0.4` | Fraction of recent signals the ML score gate keeps (adaptive quantile over last 2000 scores). Lower = fewer trades, fewer kill@6 cycles. |
| `ML_SHADOW` | unset (off) | `1` = ML scores + learns + logs but never skips/flips (observation mode). |

**SOLID preset** (`E:\portable\run.ps1 -Solid`, 2026-07-04): `STRATEGY=fcb MART_MODE=L7 FCB_CMO=1 FCB_CMO_OB=50 FCB_BODYA_MIN=1.0 FCB_RUN_MAX=2 LS_PAUSE_AT=3 KILL_AT_LOSS=auto PAYOUT_MIN=0.90`. Kill-minimized config from the 2026-07-04 research (`backtest/solid-{fetch,sweep,scan,scan-10s,h5,final}.js`): ~3× fewer kill@6 per trade, ~6× fewer per day vs the config that hit KILL-AT-LOSS on 2026-07-03. **Honest caveat:** no entry rule or indicator gate showed genuine OOS edge (everything ≈50% on 91k signals, at every horizon 10s→5min); the reduction is frequency-shaping + payout-floor economics, not prediction.

### Env vars (`tools/keepalive.js`)

| Var | Default | Effect |
|---|---|---|
| `KEEPALIVE_MS` | `40000` | Interval between clicks |
| `KEEPALIVE_PROBE` | unset | `1` = log derived spots and exit (no clicks). Always run this first after layout changes. |
| `KEEPALIVE_GRID` | `3x3` | Chart grid `ROWSxCOLS` (`3x3` for 9-chart, `2x3` for 6-chart, `1x1` for solo). |
| `KEEPALIVE_HEADER_PX` / `KEEPALIVE_FOOTER_PX` / `KEEPALIVE_SIDE_PX` | `30`/`230`/`0` | Pixels to skip from top (asset-tab strip) / bottom (Orders panel) / left (sidebar) of canvas. Defaults are calibrated for the standard 1920×993 IQ Option traderoom. |
| `KEEPALIVE_LEFT_FRAC` | `0.12` | Click point as fraction of cell width from left edge (safe-left zone). |
| `KEEPALIVE_TRADE_RIGHT_FRAC` | `0.35` | Right fraction of each cell reserved for the trade panel (HIGHER/LOWER buttons). |

### Env vars (`tools/watchdog.js`)

| Var | Default | Effect |
|---|---|---|
| `CHECK_MS` | `360000` (6 min) | How often the watchdog runs its check |
| `LOG_STALE_MIN` | `8` | Alert if `autotrader.log` not updated in this many min |
| `PLACE_FAIL_THRESHOLD` | `2` | Alert if ≥N `PLACE-FAIL` lines in recent window |
| `STALE_SKIPS_PER_ASSET` | `4` | Alert if any asset has ≥N `[skip ... fresh=false]` lines |

### Health watchdog catches
- **CDP down** (Chrome closed)
- **Log stale** (bot hung/dead; heartbeats every 5 min so >8 min means something's wrong)
- **Seed under-populated** (<60 candles per charted asset → can't compute MA60; usually means a cold-Chrome start — fix is kill + relaunch)
- **PLACE-FAIL repetition** (orders being rejected)
- **Per-asset stale feed** (one asset's price feed throttled)
- **Stuck PLACE** (place sent, never linked to a position)

Alerts include a **resume hint** built from the most recent `[hb]` heartbeat so you can relaunch with the streak preserved.

## Strategy + backtest findings

Rule (1-min digital options): SMA(7/20/60) stack + price rejects MA7 → directional signal, evaluated ~2 s before candle close.

Backtest verdict (≈9h history/asset, ~50 variants, train/test split):
- **Base rule: ~47.6% — below the 52.9% breakeven (−EV).**
- All trend/slope/body filters: no improvement.
- **Candidate:** *fade the rule + MACD(12,26,9) confirmation* on 10/20/60 → ~57.9% full / ~55% out-of-sample on a thin 40-trade OOS sample. **Not proven** beyond noise.
- **Demo vs live feeds:** demo throttles `digital-option-client-price-generated` aggressively → freeze warns. Live streams at 1 Hz consistently. Charts × demo bandwidth budget is the issue.

## Key reverse-engineered facts (details in `docs/cdp-websocket-brief.md`)
- **Place order:** `digital-options.place-digital-option` v3.0; body `{user_balance_id, instrument_id, amount, instrument_index, asset_id}`.
- **Balance ids:** practice `582558650` (type 4) · real `582558649` (type 1).
- **Spot/ATM instrument_id:** `do{asset}A{YYYYMMDD}D{HHMMSS}T1M` + `C`(HIGHER)/`P`(LOWER) + `SPT`.
- **Freshness check:** instrument expiry parsed from the symbol; tradeable while `expiry > now + 35s` (past the 30 s deadtime).
- **Win/loss:** `position-changed` `status:"closed"` → `close_effect_amount > buy_amount` = WIN, `≈ 0` = LOSS, `≈ buy` = TIE.
- **Asset ids:** US500 `1971`, USD/VND `2434`, USD/ARS `2186`, USD/DOP `2188`, XAUUSD `1857`, SOL/USD `1978`, BTC/USD `2270`, USD/SAR `2431`, EUR/USD `76`.
- **Subscribe topic (price feed):** `trading-settings.digital-option-client-price-generated` v1.0 with `routingFilters:{instrument_type, asset_id, instrument_index}` (re-fires per minute as `instrument_index` advances).
- **Sending** uses a `window.WebSocket.prototype.send` hook (Playwright can't send on the app's socket). **Never call `browser.close()` over CDP** — it can close your real Chrome.
