# MSTE_v1 — ARCHITECTURE

Version 1.0 · 2026-11-01. Native MQL5, no external DLLs, no standard-library trade classes
(raw `OrderSend`, matching this repo's EA convention, e.g. `research/eas/UEP_v1/mql5/UEP_v1.mq5`).

## 1. Layout
```
research/eas/MSTE_v1/
  mql5/MSTE_v1.mq5          controller: inputs, OnInit/OnTick/OnTradeTransaction/OnTester, journal
  mql5/MSTE/Core.mqh        shared types (Proposal), server clock, persistence (global vars),
                            audit log + trade journal, broker-specification adapter
  mql5/MSTE/Regime.mqh      indicator handles + descriptive regime classifier
  mql5/MSTE/Exec.mqh        order & position manager — the ONLY code that calls OrderSend
  mql5/MSTE/Risk.mqh        account gate, DD state machine, global entry windows, approval/sizing
  mql5/MSTE/StratA.mqh      Strategy A — Gold Range Breakout
  mql5/MSTE/StratB.mqh      Strategy B — Gold Trend / Pullback
  mql5/MSTE/StratC.mqh      Strategy C — Low-Vol Session Scalper
  mql5/MSTE/Panel.mqh       on-chart panel (presentation only; reads state, never trades)
  compile.ps1               MetaEditor build → MSTE_v1.ex5 + MSTE_v1_compile.log (repo copy)
  run_tester.ps1            one tester pass (holdout-guarded) → output/mste/<tag>/
  run_functional_tests.ps1  risk-action and entry-mode functional tests
  run_research.ps1          the pre-registered research queue (BACKTEST-PLAN §5)
  results/                  DATA_AVAILABILITY, DECISION_LOG, per-run summaries (committed)
scripts/mste_analyze.py     journal → partition metrics, cost stress, MC (aggregation only)
scripts/build_mste_setfile.py  demo preset generator (setfiles are generated, never hand-edited)
docs/mste/                  RESEARCH-SUMMARY, STRATEGY-SPEC, ARCHITECTURE, RISK-MODEL, BACKTEST-PLAN
```

## 2. Control flow (per tick)
```
OnTick
 ├─ tester holdout seal (≥ InpTesterSeal → close all, ExpertRemove)
 ├─ Risk_OnTick()        once per server second: day roll, peak, daily/total-DD/emergency state,
 │                       enforcement (delete pending / close all as configured)
 ├─ new-bar detection    M15 (also refreshes the regime label), H1
 ├─ global Friday flat   (B may opt out)
 ├─ A_OnTick(newM15)     manage → housekeep pending → (new bar) range / signal → Risk_Approve → Exec_Send
 ├─ B_OnTick(newH1)      manage → (new bar) trend / pullback / trigger → Risk_Approve → Exec_Send
 └─ C_OnTick(newM15)     manage → (new bar) session / regime / band / cost gate → Risk_Approve → Exec_Send
OnTradeTransaction(DEAL_ADD)
 ├─ ownership via DEAL_MAGIC (or the opening deal for server-side SL/TP exits)
 ├─ entry fills → module counters (A trades/side flags, OCO delete; C nightly count)
 └─ full close → trade journal row (all deals of the position id) → C loss flag → state cleanup
```
Modules never call each other. They talk to the engine only through `Proposal` →
`Risk_Approve` → `Exec_Send`, and they read shared state (`g_allowNew`, regime label).

## 3. Identity, duplicates, conflicting instructions
- Magic = `InpMagicBase + module_id` (A 61001, B 61002, C 61003 by default). Each module only
  manages positions and orders that carry its magic **and** the chart symbol. `Exec_*` refuses to
  touch any position without an MSTE magic.
- Duplicate prevention: entries are evaluated once per signal bar; before each request the
  module checks its own open positions/orders, and `Risk_Approve` re-counts account-wide
  positions, per-symbol positions, opposite exposure and aggregate risk. A's per-side/per-day
  flags are persisted, so a restart cannot re-fire the same day's signal.
- Stale pending orders: every pending order has an EA-managed expiry stored in a global variable
  (`P<ticket>_exp`). A pending MSTE order without that record (e.g. after a terminal data loss)
  is deleted as `NO_EXPIRY_STATE`.
- Conflicts: opposite positions on one symbol are refused; on **netting** accounts only one MSTE
  module may hold a symbol, and nothing is opened while a foreign position exists there.

## 4. Hedging vs netting
`ACCOUNT_MARGIN_MODE` is read at init. Hedging: positions are independent tickets per module.
Netting/exchange: the single-owner rule above applies, pyramiding is disabled, and closes use the
position ticket. **Netting behaviour is untested** (the only available tester account is hedging);
see RELEASE known issues.

## 5. Persistence and restart
Terminal global variables (`MSTE_<login>_<magicBase>_<key>`) hold: day key, day-start equity,
peak equity, peak-reset token, halt latch, daily-block latch, per-position initial SL / risk /
regime / expiry, A's daily counters, C's per-symbol nightly counters. Positions and orders are
re-identified by magic on restart (logged `ADOPT`). Ranges and indicator states are recomputed
from closed bars, which is deterministic. Not persisted: the C spread-median ring buffer (it
refills over 24 bars; until then only the absolute spread cap applies) and the in-memory
close-reason map (after a restart the journal falls back to `DEAL_REASON`).

## 6. Monitoring panel (presentation layer)
Drawn only when `InpShowPanel` is set and not in a non-visual tester run, refreshed once a second
by `OnTimer`. It shows:
- EA version, account mode (DEMO / CONTEST / TESTER / **REAL** in red) and engine state;
- hedging vs netting, symbol, spread and regime;
- open MSTE positions, floating P/L, daily P/L, DD from peak, and remaining daily risk room;
- per-module status, i.e. why a module is not trading (e.g. "cooldown: failed breakout today",
  "skip: COST reward=…", "blocked: DAILY_LOSS_BLOCK");
- the last signal, news-filter status and the last 5 errors/warnings.

The panel has no buttons and no trading code.

## 7. Live gate
`ACCOUNT_TRADE_MODE_REAL` → `INIT_FAILED` plus an `Alert` unless `InpAllowLive=true` **and**
`InpLiveConfirm="LIVE-<login>"`. v1 ships no live preset.

## 8. Build and test commands
```powershell
powershell -ExecutionPolicy Bypass -File research\eas\MSTE_v1\compile.ps1
research\eas\MSTE_v1\run_tester.ps1 -Tag t1 -Symbol XAUUSD -From 2025.01.06 -To 2025.03.28 -Model 4 -Deposit 100000
PYTHONPATH=src .venv/Scripts/python.exe scripts/mste_analyze.py --tag t1 --reveal TRAIN
```
