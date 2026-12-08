# MSTE_v1 — RISK MODEL

Version 1.0 · 2026-11-01 · Engineering defaults for **DEMO**. They are assumptions,
not guarantees of safety. A stop loss does **not** cap a loss during gaps, illiquid
fills or server outages (§6).

## 1. Account gate (evaluated in OnInit; an account switch re-initialises the EA)

| Condition | Action |
|---|---|
| Strategy Tester / optimizer (`MQL_TESTER`) | allowed |
| `ACCOUNT_TRADE_MODE == DEMO` | allowed |
| `ACCOUNT_TRADE_MODE == CONTEST` | allowed |
| `ACCOUNT_TRADE_MODE == REAL` | **INIT_FAILED** unless `InpAllowLive == true` **and** `InpLiveConfirm == "LIVE-" + login`. v1 ships with the gate closed and no live preset. A red `LIVE ACCOUNT` banner is drawn whenever the account is real, even if the gate is closed. |
| Terminal/EA algo trading disabled | trade requests skipped, logged `ALGO_DISABLED` |

## 2. Position sizing

```
risk_money   = equity × InpRiskPct/100                (default 0.25 %)
loss_per_lot = |OrderCalcProfit(side, symbol, 1.0, entry_ref, SL)|      // broker's own maths
cross-check  = (|entry_ref−SL| / tick_size) × tick_value_loss
if |loss_per_lot − cross-check| > 5 % of max(both) -> REJECT (SPEC_MISMATCH)
lots_raw     = risk_money / loss_per_lot
lots         = floor(lots_raw / vol_step) × vol_step
lots         = min(lots, InpMaxLotsPerTrade (default 1.00), SYMBOL_VOLUME_MAX)
if lots < SYMBOL_VOLUME_MIN -> REJECT (LOT_BELOW_MIN)    // never round UP into more risk
```
**Contract-size guard.** If the symbol name contains `XAU` and `SYMBOL_TRADE_CONTRACT_SIZE < 10`,
the EA refuses to initialise unless `InpContractSizeOverride > 0`. The broker has
reported 1.0 oz/lot for `XAUUSD.sc` while trading 100 oz/lot (fact, repo memory);
sizing on the reported value would oversize roughly 100×.

Sizing **never** depends on prior wins or losses (no martingale, no anti-martingale,
no recovery multiplier).

## 3. Exposure limits (checked before every new order, in this order)

| # | Limit | Default | Action on breach |
|---|---|---|---|
| 1 | Emergency halt input `InpEmergencyHalt` | false | block new entries + delete MSTE pending orders; if `InpHaltClosesAll` also close positions |
| 2 | Halt latch (set by §4 total DD) | — | same as #1 with close-all |
| 3 | Daily loss | 1.0 % | §4 |
| 4 | Max MSTE positions (account-wide, all symbols) | 3 | block new order |
| 5 | Max MSTE positions per symbol | 2 | block |
| 6 | Max positions per module per symbol | A 1, B 1 (2 if pyramid), C 1 | block |
| 7 | Aggregate open risk (Σ over open MSTE positions and pending orders of the money lost if every SL is hit, positions with SL beyond entry count 0) + new trade's risk | ≤ 0.75 % equity | block |
| 8 | Direction conflict / netting single-owner rule (STRATEGY-SPEC §0) | — | block |
| 9 | Margin: `free_margin − OrderCalcMargin(new)` must keep margin level ≥ `InpMinMarginLevel` (500 %) | — | block |
| 10 | Spread: `spread_now ≤ InpMaxSpreadPts[module]` (A/B 60 pt gold; C per C.3) | — | block (logged `SPREAD`) |
| 11 | Stops level / freeze level: SL and TP distance from market ≥ `max(stops_level, freeze_level)+1` pt | — | REJECT (never move the stop to fit) |
| 12 | Market closed / no fresh tick in 60 s / weekend | — | block |
| 13 | News blackout (§5) | off | block |

## 4. Drawdown thresholds

| Threshold | Measure | Blocks new trades | Deletes pending | Closes positions | Reset |
|---|---|---|---|---|---|
| **Daily loss** 1.0 % | `(equity − day_start_equity)/day_start_equity ≤ −1 %`; `day_start_equity` = equity at the first tick of the server day (persisted) | yes | yes | only if `InpDailyClosesAll` (default **false**) | next server day |
| **Total DD** 5.0 % | `(equity − peak_equity)/peak_equity ≤ −5 %`; `peak_equity` = running max of equity since `InpPeakResetToken` changed (persisted) | yes | yes | **yes** (default) | **manual**: change `InpPeakResetToken` |
| Emergency halt | input | yes | yes | if `InpHaltClosesAll` | input false |

All three are evaluated on every tick before any module logic. A breach is logged once
per state change (not per tick), drawn on the panel, and persisted (§7).

The EA never: widens an existing stop, removes a stop, adds to a losing position, or
increases size after a loss.

## 5. News and market-closure controls
- MT5's economic calendar is unavailable in the Strategy Tester (MetaQuotes docs, see
  `research/06`), so tester results contain **no news filter**. Live/demo: an optional
  `InpNewsFile` (Common\Files CSV `YYYY.MM.DD HH:MM,minutes_before,minutes_after,label`,
  server time) blocks new entries inside the windows. No file → filter off, panel says so.
- Market closure: `SymbolInfoSessionTrade` for the current weekday; no entries outside
  quoted sessions; global Friday flat rule (STRATEGY-SPEC §0).

## 6. Residual risks the model does NOT remove
1. **Gaps / slippage**: SL fills at the next available price. Weekend gaps on gold of $20–
   $60 and intraday flash moves have occurred (research/02 §8). At 0.25 % risk with a
   $10 stop, a $50 gap through the stop loses ~1.25 %, i.e. 5× planned risk.
2. **Spread spikes** at rollover can trigger stops (documented live event 2026-05-29 in this
   repo's memory). Mitigated only by no-entry windows; open positions remain exposed.
3. **Tester ≠ live.** Model-4 history from the broker may be cleaner than the live feed
   (`docs/SERVED_HISTORY_VS_LIVE.md`). Every backtest number is an upper-bound estimate.
4. **Platform failure**: terminal/VPS down → no trailing, no daily-loss enforcement. Server-
   side SL/TP still apply because every order is sent with a stop.
5. **Correlated exposure across symbols** in module C (USD legs) is limited only by the
   position count and aggregate-risk caps, not by a correlation model.

## 7. Persistence (restart/reconnect safety)
Terminal global variables, keyed `MSTE_<login>_<magicBase>_<name>`:
`day` (yyyymmdd), `day_start_eq`, `peak_eq`, `peak_token`, `halt`, `A_day_trades`,
`A_fail_day`, `C_<sym>_day`, `C_<sym>_trades`, `C_<sym>_loss`.
Global variables survive normal restarts. They are flushed to disk with `GlobalVariablesFlush()` on every risk-state change, after every fill/close, at deinit and at most once a minute otherwise, so a terminal crash loses at most ~60 s of non-critical state (v1.0.2; verifier P2-a). Positions and
pending orders are re-adopted by magic number; module state that cannot be reconstructed
(e.g. A's range) is recomputed from closed bars, which is deterministic.

## 8. Audit log
`Common\Files\MSTE_<login>_<symbol>_<tag>.csv`, one row per event:
`time,module,symbol,event,side,price,sl,tp,lots,risk_money,retcode,reason,regime,detail`.
Events: INIT, DEINIT, SIGNAL, SKIP(reason), RISK_BLOCK(limit), REQUEST, RESULT, MODIFY,
CLOSE(reason), DEAL, HALT, DAILY_BLOCK, ADOPT, ERROR. A separate trade journal
(`MSTE_trades_<tag>.csv`) holds one row per closed position for analysis.
