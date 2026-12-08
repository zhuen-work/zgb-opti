# MSTE_v1 — STRATEGY SPEC (Multi-Strategy Trading Engine)

Version 1.0 · 2026-11-01 · Status: **SPEC for DEMO research only** — no live deployment.
Companion docs: `RISK-MODEL.md`, `ARCHITECTURE.md`, `BACKTEST-PLAN.md`, `RESEARCH-SUMMARY.md`.

> Every rule below is **OUR HYPOTHESIS**. None of it is, or claims to be, the algorithm of
> Goldie Razor, Quantum Queen or Forex Fury. Their public descriptions only inspired the
> *category* of each module (see `research/01..05`).

---

## 0. Conventions (apply to every module)

| Item | Definition |
|---|---|
| Clock | MT5 **server time** (Vantage: UTC+2 winter / UTC+3 US-summer, NY-close pegged). Session windows are written in server time; they stay aligned to London/NY opens except in the 2–3 yearly US/EU DST-mismatch weeks (accepted, documented). |
| Closed bar | Shift `1` on the stated timeframe. **No rule reads shift 0** (the forming bar) except the live bid/ask for order prices and the intrabar trailing check documented in A.6. |
| Evaluation event | A module evaluates entries once, on the first tick of a new bar of its *signal timeframe*. A signal that "fires on bar t" acts at the first tick of bar t+1. |
| Indicators | MT5 built-ins on closed bars: `iMA(EMA)`: α = 2/(n+1); `iATR(n)`: simple mean of true range over n bars (MT5 definition); `iADX(14)`: MT5 ADX; `iBands(20, 2.0, PRICE_CLOSE)`. |
| Price units | `pt` = `SYMBOL_POINT`. Distances in $ for XAUUSD are price units (1.00 = 100 pt at 2 digits). |
| R | Initial risk distance = |entry_ref − initial SL|. "1R" = that distance. |
| Global no-entry windows | server time in `[23:30, 01:30)` (rollover, measured spread blow-out); Friday ≥ 20:00; Saturday/Sunday; symbol trade session closed (`SymbolInfoSessionTrade`). |
| Global flat rule | All MSTE positions closed and pending orders deleted at the first tick ≥ **Friday 22:30** server. (Module B can opt out: `InpB_HoldWeekend`, default false.) |
| Direction conflict | A module may not open a position opposite to an existing MSTE position on the same symbol (any module). On **netting** accounts only one module may hold the symbol at a time. |
| Duplicates | A module never holds more than its own `MaxPositions` on a symbol and never has a pending order and a position of the same side simultaneously. Ownership = magic number (`InpMagicBase + module_id`, A=1, B=2, C=3). |

Each module has a master switch (`InpA_Enable`, `InpB_Enable`, `InpC_Enable`) and a
symbol allow-list (`InpA_Symbols`, …; default `XAUUSD` for A/B, `EURUSD,GBPUSD,USDJPY` for C).
A module whose list does not contain the chart symbol (prefix match, so `XAUUSD.sc` matches
`XAUUSD`) is idle and says so on the panel.

All risk / sizing / guard rules are in `RISK-MODEL.md`; a module only proposes
`{side, entry type, entry price, SL, TP, reason}` — the risk engine sizes and may veto it.

---

## Strategy A — Gold Range Breakout (`GRB`, module_id 1)

Signal timeframe **M15**; trend filter **H4**; volatility normaliser **D1**.

### A.1 Range construction (once per server day)
```
RangeStart = InpA_RangeStartHour:00 (default 03:00)
RangeEnd   = InpA_RangeEndHour:00   (default 10:00)   // London open in server time
bars = M15 bars with open time in [RangeStart, RangeEnd) of the current server date
require count(bars) >= 0.8 * expected (28 at defaults)  else  day = NO_RANGE
RH = max(high(bars)); RL = min(low(bars)); W = RH - RL; MID = (RH + RL)/2
ATRd = iATR(D1,14) at shift 1                // completed days only
ATRm = iATR(M15,14) at shift 1 at the time of evaluation
```
The range is final at the first tick of the M15 bar opening at `RangeEnd`.

### A.2 Day eligibility
```
W/ATRd in [InpA_MinRangeD1 (0.15), InpA_MaxRangeD1 (0.70)]     else skip day (log RANGE_SIZE)
trend (if InpA_TrendFilter, default true):
    up   = H4 close[1] > EMA(H4, InpA_TrendEMA=50)[1]
    down = H4 close[1] < EMA(H4,50)[1]
    long allowed only if up; short only if down
else both sides allowed
```
The H4 trend is re-read at each evaluation (it can flip intraday; the side allowed is the
one valid at the moment the order is created).

### A.3 Entry modes (`InpA_EntryMode`)
Buffer `B = InpA_BufferATR (0.10) × ATRm`. Long level `LL = RH + B`; short level `SL_ = RL − B`.
Entry window `[RangeEnd, InpA_EntryEndHour:00 (17:00))`.

* **0 = STOP (immediate):** at RangeEnd, place BUY_STOP at LL (if long allowed) and SELL_STOP
  at SL_ (if short allowed). Expiry = EntryEnd (deleted by the EA, not broker expiry).
  OCO: when one fills, the other is deleted immediately.
* **1 = CLOSE-CONFIRM (default):** on each new M15 bar inside the window, if the closed bar
  is the *crossing* bar — `close[1] > LL and close[2] <= LL` (long) / `close[1] < SL_ and
  close[2] >= SL_` (short) — and no A trade yet today on that side → market order at the next
  tick. Later bars that merely remain beyond the level never trigger (no chasing; amended
  v1.0.1 after the smoke run showed vetoed signals re-firing on every subsequent bar,
  before any P&L was observed). The bar must also satisfy
  `high[1] - low[1] <= InpA_MaxBreakBarATR (2.5) × ATRm` (no chasing a spike bar).
* **2 = RETEST:** a close-confirm event (as mode 1) *arms* a retest: place BUY_LIMIT at
  `RH` (SELL_LIMIT at `RL`) valid for `InpA_RetestBars (6)` M15 bars or until EntryEnd,
  whichever first. If price instead closes back inside the range before fill → disarm.

Max one A trade per side per day, and at most `InpA_MaxTradesDay (2)` A trades per day.
After a **failed breakout** (A.5) no further A entries that day (`cooldown = rest of day`).

### A.4 Initial stop and target
```
long:  SL = MID - 0 ; distance d = entry_ref - SL
short: SL = MID     ; d = SL - entry_ref
if d < InpA_MinStopATR (1.0) × ATRm  -> SL moved so that d = 1.0 × ATRm (wider, never tighter)
if d > InpA_MaxStopD1 (0.50) × ATRd   -> REJECT signal (log STOP_TOO_WIDE); never shrink the stop
TP = entry_ref ± InpA_RR (2.0) × d
```
`entry_ref` = order price for STOP/LIMIT modes; current ask (long) / bid (short) for market.

### A.5 Failed-breakout exit
For `InpA_FailBars (4)` M15 bars after entry: on each new bar, if the closed bar's close is
back inside the range (`close[1] < RH` long / `> RL` short) **and** the position is below
+0.5R → close at market, reason `FAILED_BREAKOUT`, cooldown rest of day. No reversal
entry is taken (reversal is listed as a rejected alternative in RESEARCH-SUMMARY).

### A.6 Trade management
* Break-even: when bid (long) reaches `entry + InpA_BE_R (1.0) × d`, move SL to
  `entry + current spread` (short mirrored). Once only.
* Trailing: after `InpA_TrailStart_R (1.5) × d` reached, on each new M15 bar set
  `SL = max(SL, highest_bid_since_entry − InpA_TrailATR (2.0) × ATRm)`. SL only ever moves
  in the trade's favour.
* Time exit: close at first tick ≥ `InpA_ExitHour:00 (22:00)` server.

---

## Strategy B — Gold Trend / Pullback (`GTP`, module_id 2)

Trend timeframe **H4**; signal timeframe **H1**.

### B.1 Trend state (re-evaluated on each new H1 bar, closed H4 bar)
```
up   = EMA(H4,50)[1] > EMA(H4,200)[1]  and  close_H4[1] > EMA(H4,50)[1]  and  ADX(H4,14)[1] >= InpB_MinADX (20)
down = EMA(H4,50)[1] < EMA(H4,200)[1]  and  close_H4[1] < EMA(H4,50)[1]  and  ADX(H4,14)[1] >= 20
```

### B.2 Pullback + trigger (long; short is the exact mirror)
On each new H1 bar, with `e20 = EMA(H1,20)`, `e50 = EMA(H1,50)`, `A1 = iATR(H1,14)[1]`:
```
pullback = exists k in 1..InpB_PullbackBars (4): low_H1[k] <= e20[k]        // touched the fast mean
intact   = close_H1[1] > e50[1]                                               // did not break the slow mean
trigger  = close_H1[1] > e20[1]  and  close_H1[1] > high_H1[2]  and  close_H1[1] > open_H1[1]
if up and pullback and intact and trigger -> BUY at market (next tick)
```

### B.3 Initial stop and target
```
swing = min(low_H1[1..InpB_SwingBars (5)])
SL = swing - 0.25 × A1
d  = entry_ref - SL
if d < 1.0 × A1  -> SL = entry_ref - 1.0 × A1
if d > InpB_MaxStopATR (3.0) × A1 -> REJECT (STOP_TOO_WIDE)
TP = entry_ref + InpB_TP_R (3.0) × d            // hard target; trailing usually exits first
```

### B.4 Management and exits (on each new H1 bar unless noted)
* Break-even at `InpB_BE_R (1.0)` R (tick-level check, once).
* Chandelier trail after `InpB_TrailStart_R (1.0)` R:
  `SL = max(SL, highest_high_H1_since_entry − InpB_TrailATR (3.0) × A1)`.
* Trend exit: if B.1 `up` becomes false **and** `close_H4[1] < EMA(H4,50)[1]` → close at market (`TREND_EXIT`).
* Time stop: close after `InpB_MaxHoldBars (120)` H1 bars (5 trading days).
* Weekend: global Friday flat rule unless `InpB_HoldWeekend = true`.

### B.5 Bounded pyramiding — EXPERIMENTAL, default OFF (`InpB_Pyramid = false`)
Only adds **in profit**, never averages down:
```
allowed only if: existing B position on symbol has SL at or beyond its entry (risk-free)
                 and a fresh B.2 signal fires in the same direction
                 and B entries open < InpB_MaxEntries (2)
new entry sized normally; aggregate open risk caps (RISK-MODEL §3) still apply
```
Worst case is bounded and measurable: total risk ≤ `MaxEntries × risk_per_trade`, and the
first leg is risk-free when the second opens, so the aggregate stop-out loss ≤ 1 × risk_per_trade
(+ gap/slippage, RISK-MODEL §6). **No averaging-down grid is implemented in the EA**; the
bounded-grid alternative is evaluated only analytically in `research/02-quantum-queen.md`.

---

## Strategy C — Low-Volatility Session Scalper (`LVS`, module_id 3)

Signal timeframe **M15**. Default symbols EURUSD, GBPUSD, USDJPY (subject to test).

### C.1 Session and regime eligibility (evaluated on each new M15 bar)
```
window: server time in [InpC_StartHHMM (01:30), InpC_EndHHMM (07:00))
lowvol:   bandwidth = (BBup[1]-BBlo[1]) / BBmid[1];  pct = percentile rank of bandwidth[1]
          among the previous InpC_BWLookback (480) closed M15 bandwidths;  pct <= InpC_MaxBWPct (0.40)
ranging:  ADX(M15,14)[1] < InpC_MaxADX (22)
calm bar: high[1]-low[1] <= InpC_MaxBarATR (2.0) × iATR(M15,14)[2]
```

### C.2 Entry (mean reversion to the 20-bar mean)
```
long  if close[1] < BBlo[1] and close[1] > low[1] (bar closed off its low)
short if close[1] > BBup[1] and close[1] < high[1]
TP = BBmid[1] (fixed at signal time)
SL = entry_ref ∓ InpC_SL_ATR (1.5) × iATR(M15,14)[1]
```

### C.3 Cost gate (the module's core protection)
```
spread_now   = ask - bid
spread_ref   = median of spread sampled at each of the last 96 M15 bar opens (EA-maintained)
reject if spread_now > InpC_MaxSpreadPts (per symbol default 20 pt = 2.0 pips)
reject if spread_now > InpC_SpreadVsMedian (1.5) × spread_ref
reward = |TP - entry_ref|
reject if reward < InpC_MinRewardCost (3.0) × (spread_now + InpC_ExtraCostPts (0) × pt)
reject if reward < 0.5 × |entry_ref - SL|          // reward:risk floor 0.5
```

### C.4 Exits and limits
* TP / SL server-side; time exit after `InpC_MaxHoldBars (8)` M15 bars or at `InpC_FlatHHMM (08:00)`.
* Max `InpC_MaxTradesNight (2)` per symbol per server day; after **one losing C trade** on a
  symbol that day, no more C trades on that symbol that day.
* Max 1 open C position per symbol.
* News: optional blackout file (RISK-MODEL §5); no live calendar is used in the tester.

---

## Rejected / deferred (see RESEARCH-SUMMARY for reasons)
Martingale or lot multipliers (never) · averaging-down grid in the EA (analytic study only) ·
reversal entry after failed breakout · ML gating · live news calendar dependency.
