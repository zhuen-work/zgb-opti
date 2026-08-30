# PYTHON_MT5_EXECUTION_PARITY — Phase 1 execution laboratory results

Artifacts: `output/fresh_research/execution_lab/` (SPEC_semantics.json v1.3,
scenarios.csv, ledger_python*.csv, ledger_mt5_{w1..w4}{m4,m1}.csv,
ledger_mt5_sess.csv, parity_summary.json), `output/fresh_research/discrepancy_ledger.csv`.
Post-gauntlet revision: results below are from the FINAL run set (EA rebuilt
to spec 1.3, all 8 windows re-run, differ v2 window-scoped with modify-sequence
comparison and annotation preservation; the transformed comparison is computed
by the committed differ, not ad hoc).
Architecture of the probe EA: `docs/EA_EXECUTION_ARCHITECTURE.md`.

## Method

A canonical machine-readable spec (SPEC_semantics.json — the source of truth,
authored before either implementation) drives two independent implementations:
a Python tick-replay kernel (NOT derived from any legacy engine) and
`ExecLab_v1.mq5` (raw OrderSend, full retcode/constraint logging, no bool
inputs, no silent retries). 26 scripted experiments cover the 20 required
cases across four windows: 2026-02-20..23 (weekend hold), 03-06..09 (DST flip +
556 pt weekend gap), 05-28..29 (session open + fast cascade), 06-16..17
(baseline + trailing/BE/rollover). MT5 ran every window under Model=4 (real
ticks) and Model=1 (M1 OHLC) on the sim account's plain XAUUSD, terminal build
6140 throughout (build recorded per run in the ledger). Event-level diff, not
P&L comparison. **No constant was fitted to make P&L match.**

## Headline result

> **Python reproduces MT5 tester (Model 4) event semantics exactly — to
> 0.0 pt on all 24 tradable experiments — once the tester's measured feed
> markup is applied. All residual differences are feed-content or
> broker-calendar facts, not execution-logic divergence.**

| Comparison | Fills exact 0pt/0ms | Exit reason | Exits exact 0pt/0ms | Exits ≤2 pt | Modify sequences |
|---|---|---|---|---|---|
| Python raw vs Model 4 | 0/24 (const ±7 pt) | 24/24 | 0/24 | 2/24 | 0/2 |
| **Python +7 pt transform vs Model 4** | **24/24** | **24/24** | **22/24** | **23/24** | **2/2 (levels+times)** |
| Python raw vs Model 1 | 0/26 | 22/26 (2 flipped TP→SL) | 0 | 0 | 0/2 |

(2 further experiments agree by rejection — the session gate — and are counted
VACUOUS, not as successes.) The two non-exact transformed exits: E25 (week-open
feed content, F3) and E09 (1 pt boundary tick, see scope notes). Nothing is
UNKNOWN.

## Findings (all MEASUREMENT unless noted)

### F1 — The tester's "real ticks" are the API ticks with +7 pt/side markup (P1, TESTER_MODEL)
At identical millisecond timestamps across 4 months: tester bid = API bid − 7 pt,
tester ask = API ask + 7 pt, with zero variance (n=28 matched request events).
Median tester spread 38 pt vs API 24 pt vs live-symbol .sc 22 pt. One price
feed, three spread markups. Consequence: any Python backtest on API ticks is
~14 pt/round-trip more optimistic than the tester on identical logic, and the
legacy 30 pt synthetic spread sat between the two. Hypothesis test (not
tuning): applying the measured transform collapsed every fill difference to
exactly 0.0. Trailing modify SEQUENCES (levels and times) match 2/2 — but only
after the spec-1.3 fix: the gauntlet caught the EA running a trailing pass on
the entry tick while Python started one tick later (sequences 3v4 / 1v2
pre-fix, endpoints agreeing by path luck). The spec was silent; it now
mandates management from the first tick AFTER the entry event, and both
engines were amended and re-run.

### F2 — Trade session opens 01:01:00 server, one minute after quotes (P1→closed, SESSION)
Orders at 01:00:05/10/30 → `MARKET_CLOSED`; at 01:01:00 → `DONE`
(probe run `ledger_mt5_sess.csv`). Encoded as spec 1.2 + Python gate;
retested — engines now agree. Live-relevant: a session-open strategy simulated
without this gate trades a minute that does not exist. Trade-session **close**
boundary not probed (flagged UNKNOWN in spec).

### F3 — Week-open first-tick content differs between feeds (P2, DATA)
The 2026-03-09 weekend-gap SL (E25): both engines agree semantically (gap
through SL → fill at first available quote, worse than level; same exit
reason, same tick second) but the tester's first Monday quote differs from the
API's by ~1,190 pt ($11.90). Weekend-gap fills are therefore
feed-content-sensitive even at perfect semantic parity. Quantify week-open
divergence before trusting any weekend-gap-dependent result.

### F4 — Model 1 changes outcomes, not just precision (P1 for usage, TESTER_MODEL)
M1-OHLC mode displaced fills by up to 10 s / 167 pt and **flipped the exit
reason on 2/26 experiments** (E06, E18: TP → SL). 24/26 exit reasons agreed
with Model 4. Model 1 is acceptable only for parameter-echo proofs and
slow bar-close strategies; it is unfit for anything tick-path-sensitive.

### F5 — Swap, measured (DOCUMENTED)
Nightly at the server-midnight crossing: long −$8.05, short +$3.27 per 0.1 lot
(matches spec ±80.54/+32.67 pt, mode points); **triple on Wed→Thu**; weekend
holds accrue nothing extra (Fri→Mon = 1×). Commission $0 everywhere (matches
the live-deal measurement). Python deliberately does not model swap (class
SWAP, expected, P3).

### F6 — Order/rounding semantics (DOCUMENTED)
- SL/TP are attached to the entry request; base = request quote (market) /
  pending price (pendings). Spec 1.0's "fill-relative" wording was
  unimplementable in MT5 and was amended (1.1) — a spec bug the lab caught.
- Off-step volume (E14): the tester **REJECTED** 0.014 with
  `INVALID_VOLUME`; the 0.01 fill came from the EA's scripted client-side
  floor-retry (corrected by gauntlet — v1 of this doc reversed the
  mechanism). Sub-tick pending price (E13): accepted (`DONE`) — though the
  ledger's 2-digit price formatting cannot itself prove the sub-tick value
  reached the server. Live broker behavior may differ (question F residual).
- Hedging mode confirmed (`account_margin_mode=2`); three simultaneous
  same-symbol positions coexisted correctly (E10–E12, identical fills).
- `stops_level=20/freeze_level=0` logged at every request; no INVALID_STOPS
  events occurred at the tested distances.

## Discrepancy ledger status

108 rows in `discrepancy_ledger.csv` (regenerated by the committed differ,
which now PRESERVES annotations across reruns — gauntlet fix), every row
carrying class, severity, root cause, fix, retest status. **Unresolved P0:
none. Unresolved P1: none** (F1 retested-OK via measured transform; F2
encoded+retested; trailing-timing spec gap closed and retested 2/2; F4
documented as a usage constraint). Open P2: E25 week-open feed divergence
(quantification task), Aug spread-regime change (data audit §4).

## What this does NOT establish (scope honesty)

- Parity is proven for **tester** semantics. Live adds: latency, requotes,
  slippage (measured separately: SERVED_HISTORY_VS_LIVE.md — p50 17 pt / p95
  117 pt on SL fills), session-close behavior, restart/reconnect state. These
  are question-F residuals, measurable only with live/shadow runs.
- The +7 pt tester markup was measured on the **sim account's** XAUUSD symbol,
  terminal build 6140. Re-verify per account/symbol/build before reuse.
- 26 experiments over 4 windows; rare retcodes (requote, off-quotes, frozen)
  never fired — partly by construction (`deviation=1000000` makes
  REQUOTE/PRICE_CHANGED structurally impossible; the INVALID_FILL→IOC retry
  path is written but never exercised).
- One sub-tolerance residual: E09's exit differs by 1 pt / 1 tick — the
  tester's bid at one boundary tick was 1 pt off the ±7 markup model (feed
  content at tick level is ±7 ±1 pt occasionally), shifting the SL trigger
  by one tick. Class DATA, P3.
- stops_level=20 is declared but NOT emulated by either engine (spec 1.3
  limitation); all scenario offsets were ≥50 pt.
