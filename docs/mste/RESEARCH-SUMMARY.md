# MSTE_v1 — RESEARCH SUMMARY

Version 1.0 · 2026-11-01 · Multi-Strategy Trading Engine (DEMO research).
Detail lives in `research/01..06`, `docs/mste/*`, `research/eas/MSTE_v1/results/*`.

## Executive summary (plain English)
- **Commercial EAs:** none of Goldie Razor, Quantum Queen (X) or Forex Fury publishes enough to
  reproduce it, and none has performance evidence we could verify. Every figure we found was a
  vendor claim. We used their public descriptions only to choose three strategy *categories*.
- **What we built:** an original MT5 EA with three switchable modules (gold range breakout,
  gold trend/pullback, forex quiet-hours scalper) behind one shared risk engine. It sizes from
  the broker's real contract specs and never rounds up. It enforces daily-loss, total-drawdown
  and emergency halts, puts a stop on every order, writes full audit logs and an on-chart panel,
  and refuses to run on a real-money account. It compiles cleanly, and every risk action was
  exercised in the MT5 tester.
- **What the evidence says: NO-GO for all three modules.** On ~22 months of real broker ticks,
  split chronologically into train/validation/test, with costs added:
  - the breakout loses (and loses clearly on 2020–24 data);
  - the scalper loses clearly (t ≈ −4);
  - the trend/pullback module is slightly positive (+0.04–0.06 R per trade) but statistically
    indistinguishable from zero. A simpler "just follow the H4 trend" baseline does better, so
    the result is gold's 2024–26 bull run, not the strategy.
- **Recommendation:** do not forward-test any module as an edge trial. The EA is usable as a
  tested, safe *chassis* for future, separately pre-registered hypotheses, and for a demo
  engineering shakedown.

## Part A — What we learned about the three commercial EAs
| | Goldie Razor | Quantum Queen / QQ X | Forex Fury |
|---|---|---|---|
| How it publicly claims to work | XAUUSD M15 range breakout; H4 EMA 50 side filter; buy/sell stops beyond the range; 6-level ladder trail; on a failed breakout, close and reverse [vendor] | XAUUSD multi-strategy "trend-following" engine that builds positions as a grid; settings locked; hedging account; 2-decimal gold only [vendor, via resellers] | Low-volatility, range-based forex scalper run ~1 hour/day (20:00–20:59 UTC or Frankfurt open), one pair per account, spread cap; martingale and "Dynamic Retrace" exist as options [vendor] |
| Independently supported | Nothing beyond the vendor page | Developer identity; QQ X dates/versions (reviewer); one user report of a 30 % DD live grid event | Nothing (Myfxbook pages not accessible here) |
| Unknown | Sessions, sizing, SL/TP, range limits, recovery-lot size | Spacing, lot growth, basket TP/SL, max exposure, real live record | Range definition, entry trigger, TP/SL, default stop-loss presence, DST handling |
| Main strength (inference) | Simple, explainable, trend-aligned | Smooth equity while the grid recovers | Trades the cheapest-volatility hour; tiny exposure time |
| Most serious failure | Whipsaw/false breaks; reversal-on-reversal | Sustained one-way move → account-level loss (generic-grid maths: 1.3× lot step → margin call after a $39–84 move on $1k; gold moved ≈$710 on 2026-01-30) | Spread/liquidity shock at rollover; one stop erases many small wins (5/30-pip geometry needs ≥ 90 % wins at 1.5-pip cost) |

The headline finding: **none of the three has evidence of an edge that we could verify.** All
performance figures are vendor claims, mostly relayed by VPS resellers. The useful output of
Phase 1 is a set of generic *design categories*, and a list of mechanisms to avoid (martingale,
averaging down without a cap, no-stop defaults, recovery sizing, server-hour windows without DST
reasoning).

## Part B — What we should build
**Architecture:** one EA with three independent modules behind a single risk engine and a single
order manager (`ARCHITECTURE.md`). Each module has its own switch, magic number, journal and test
runs, so it can be validated and deployed as if it were a separate EA, while the account-level
limits stay shared.

| Module | Design (OUR hypothesis) | Inspired by (category only) |
|---|---|---|
| A — Gold Range Breakout | 03:00–10:00 server-time range; width 0.15–0.70 × D1 ATR; H4 EMA 50 side filter; entry on the M15 *crossing* close (or stop/retest variants); stop at range midpoint (≥ 1 × M15 ATR, ≤ 0.5 × D1 ATR, never shrunk); 2R target; BE at 1R; ATR trail after 1.5R; failed-breakout exit plus a rest-of-day cooldown; flat by 22:00 | Goldie Razor |
| B — Gold Trend/Pullback | H4 EMA50/200 alignment + ADX ≥ 20; H1 pullback to EMA20 holding above EMA50; trigger close above the prior high; swing stop (1–3 × H1 ATR); 3R target; BE 1R; 3 × ATR chandelier; trend exit; 5-day time stop. Optional in-profit pyramiding (max 2 entries), **no averaging down** | Quantum Queen's trend/multi-strategy concept, with the grid removed |
| C — Low-Vol Session Scalper | 01:30–07:00 server time; Bollinger bandwidth ≤ 40th percentile and ADX < 22; reversion from a band close back to the 20-bar mean; 1.5 × ATR stop; **cost gate** (reward ≥ 3 × spread, spread ≤ 1.5 × rolling median, absolute cap); 8-bar time stop; max 2 trades per night, stop after one loss | Forex Fury's concept |

**Shared risk engine:**
- 0.25 % equity risk per trade, sized from the broker's own profit calculation and cross-checked
  against tick value; never rounded up;
- aggregate open-risk cap 0.75 %; position caps;
- 1 % daily loss block (pending orders deleted);
- 5 % peak-equity halt (latched; closes positions);
- emergency halt, margin-level floor, spread/stops-level checks, news blackout file, Friday flat;
- a live-account gate that refuses to start on a real account (`RISK-MODEL.md`).

**Engineering complexity (as built):** ~1,600 lines of MQL5 in 9 files. Tooling: compile script,
holdout-guarded tester runner, functional-test and research queues, a journal analyser and a
setfile generator.

**Dependencies:** MT5 build 6140; a Vantage demo account (hedging); broker real ticks
(available from 2024-10-16 for XAUUSD); Python with numpy for analysis only.

**Design decisions and rejected alternatives:**
| Decision | Rejected alternative | Why |
|---|---|---|
| Close-confirm crossing entry as A's default; stop-order and retest as tested variants | Stop orders only | The repo's own ORB stop-fill artefact (D-06) makes stop-order results the least trustworthy |
| Failed breakout = exit + cooldown | Close-and-reverse "recovery" | A reverse entry is a separate hypothesis; it would double exposure to whipsaw days |
| No grid in the EA; bounded-grid maths only in `research/02` §8 | Bounded grid as module B | Worst case depends on spacing × levels × gap; it cannot be made comparable to 0.25 %-risk trades without a hard basket stop, which turns it into a different strategy |
| In-profit pyramiding only, default off | Averaging down | Averaging down raises size when wrong |
| Regime classifier logs, not gates | Regime gates on every module | Gating needs evidence first; the per-trade regime label measures whether it would help |
| Server-time windows (NY-close-pegged broker) | UTC windows + DST table | Vantage server time follows NY close, so London/NY opens stay fixed in server time except in 2–3 DST-mismatch weeks a year (accepted, documented) |
| One binary, per-module isolation | Three EAs | The shared account-level risk state is simpler in one engine; deploying one module per chart instance gives the same isolation |
| ML/adaptive filters | — | Out of scope; the repo's prior ML gates showed no edge (memory, LEGACY-UNVERIFIED) |

## Part C — What we have built (completed vs planned)
**Completed and verified**
| Item | Status | Evidence |
|---|---|---|
| EA source `research/eas/MSTE_v1/mql5/MSTE_v1.mq5` + 8 includes (v1.02, ~1,600 lines) | done | — |
| Compilation (MetaEditor build 6140) | **0 errors, 0 warnings** | `mql5/MSTE_v1_compile.log`; `MSTE_v1.ex5` in repo and in MT5 `Experts\MSTE_v1\` (identical md5) |
| Modules A, B, C per spec | done | journal rule audits by the independent verifier: 0 violations |
| Shared risk engine (sizing, caps, daily/DD/emergency halts, margin, stops-level, spread, news file, Friday flat, live gate) | done | functional tester runs `output/mste/ft2_*` on v1.02 |
| Holdout protection (runner refuses ToDate ≥ 2026-09-01; EA self-stops at seal; analyser aborts) | done | `ft2_seal` run; all tester.ini ToDate ≤ 2026-08-28 |
| Regression after each code change | done | byte-identical journals (XAU and EU) |
| Research queue: 15 tester runs (Model 4 real ticks + 2 Model-1 runs) | done | `output/mste/*`, `results/RESULTS.md` |
| Analysis tool (partition metrics, cost stress in R, bootstrap CI, MC, Wilson, regime split, concentration) | done | `scripts/mste_analyze.py` (recomputed independently: exact match) |
| Demo presets (engineering shakedown only), generated + tester Init echo | done | `configs/sets/mste_v1_demo_shakedown_{xau,fx}.set`, `output/mste/echo_*` |
| Independent verifier (GAUNTLET), 1 repair loop | 4 × P2 found → fixed and re-verified; 0 P0/P1 | DECISION_LOG row 5; OPEN_ISSUES (P3) |

**Tests passed:** compile; 9 functional tests (daily block keep/close, DD halt + close + latch,
emergency halt, stop-order OCO + expiry, retest limit, pyramid adds, news block, holdout seal);
2 regression checks; 2 preset Init echoes.

**Not tested / NOT VERIFIED:** netting accounts (only a hedging account is available);
terminal crash/restart persistence (code review only; flushes added); the live MT5 calendar
(no calendar exists in the tester); behaviour on brokers other than Vantage; any live or demo
forward execution; mode-2 retest "disarm" path; the 250 ms delay stress and the combined A+B
book run were not executed because every module was already NO-GO (they gate GO decisions only).

**Unresolved (P3, recorded in `docs/claude-ops/OPEN_ISSUES.md`):** B can re-fire a signal after
a restart inside the same H1 bar; a trailing stop that would land beyond the market is skipped;
`GVDel` does not mark state dirty; the runner prints full-window balances.

## Part D — What the evidence shows
Full tables: `research/eas/MSTE_v1/results/RESULTS.md`. Decision trail:
`results/DECISION_LOG.md`. Data provenance: `results/DATA_AVAILABILITY.md`.

| Module | TRAIN E[R] | VAL E[R] | TEST E[R] | Pooled 95 % CI includes 0? | Beats ablation? | Verdict |
|---|---|---|---|---|---|---|
| A Range Breakout | −0.028 (97) | −0.244 (34) | +0.076 (42) | yes | no (filters inconsistent) | **NO-GO** |
| B Trend/Pullback | +0.041 (109) | +0.038 (53) | +0.056 (55) | yes | **no** (no-pullback baseline better) | **NO-GO (borderline)** |
| C Session Scalper (3 pairs) | −0.261 (189) | −0.344 (87) | −0.106 (52) | **no — significantly negative** | no (gates cut trades, not losses) | **NO-GO** |

(Expectancy in R per trade after the cost stress; trade counts in brackets.)
- **Risk exposure (measured):** worst single trade −1.83 R; longest losing streak 12 (A VAL).
  Max equity DD over the full window 2.9–3.1 % for A and B at 0.25 % risk. MC p95 max DD
  1.9–6.2 % per partition for A/B and up to 17.7 % for C. No catastrophic-tail pattern: hard
  stops, no grid.
- **Robustness findings:** A's best variant on TRAIN (stop orders) reversed on VAL; the regime
  labels show no predictive value; B's profit concentrates in single months (> 100 % of net R
  per partition); B's 2020–24 sign check is ~0.
- **Data caveats:** real ticks exist only from 2024-10-16. ~5.3 % of minutes in the window were
  silently replaced by generated ticks even though the report claims 100 % quality. The 2020–24
  runs are low fidelity. The tester is not live (D-01).
- **Process caveats:** see DECISION_LOG row 5 (estimated log times, a disclosed killed partial
  run, full-window aggregates visible early) and the PF-definition sensitivity for B. None of
  them changes a verdict: every NO-GO also holds on at least one other rule.

**Verdict for further demo testing: NO-GO** (no module qualifies as an edge trial).

## Part E — What happens next
**Specific remaining work (only if pursuing the idea further):**
1. Treat any new idea as a **new pre-registered hypothesis**, not a v1 tweak. Promoting a v1
   variant (e.g. A mode 0, the B no-pullback baseline) would be selection on observed data.
   The most defensible candidate is the plain H4-trend gold follower, which converges on
   this repo's existing TSMOM evidence (GoldTrend/GoldBook). It should be evaluated in that
   program, not inside MSTE.
2. Close the research access gaps in a normal browser: MQL5 listings and changelogs,
   Myfxbook pages.
3. Netting-account test on a netting demo; a crash/restart drill on demo.

**Install (demo only):**
1. Copy `research/eas/MSTE_v1/mql5/` (the `.mq5`, the `MSTE/` folder and `MSTE_v1.ex5`) to
   `<MT5 data folder>\MQL5\Experts\MSTE_v1\`, or run `compile.ps1`.
2. Log into a **Vantage demo** account (the EA refuses real accounts).
3. Copy `configs/sets/mste_v1_demo_shakedown_xau.set` (XAUUSD chart, M15) or `..._fx.set`
   (EURUSD/GBPUSD/USDJPY, M15) to `MQL5\Profiles\Tester` or load it via Inputs → Load.
4. Gold modules need roughly **≥ $30k demo equity** at 0.25 % risk; below that, the 0.01-lot
   minimum makes the EA refuse entries (`LOT_BELOW_MIN`) instead of over-risking.

**Strategy Tester (safe):**
```powershell
research\eas\MSTE_v1\run_tester.ps1 -Tag mytest -Symbol XAUUSD -From 2025.01.06 -To 2025.06.27 -Model 4 -Deposit 100000
PYTHONPATH=src .venv/Scripts/python.exe scripts/mste_analyze.py --tag mytest --reveal TRAIN
```
Always use Model 4. Check `tester_log_excerpt.txt` for `real ticks discarded` lines. Never set
`ToDate` ≥ 2026-09-01 (the sealed holdout; the runner refuses it). Close MT5 afterwards.

**Supervised demo shakedown (engineering only, not an edge trial):** attach one instance per
symbol with one module enabled and keep `InpAllowLive=false`. Check the panel once a day, and
the audit CSV `Common\Files\MSTE_<login>_<symbol>_<tag>.csv` and the journal
`MSTE_trades_<symbol>_<tag>.csv`. Exercise one restart while a position is open, and confirm
that the `ADOPT` line appears and the stop is unchanged.

**Criteria before reconsidering any strategy for a forward edge trial:** a new hypothesis
pre-registered before data, then all of the following on fresh real-tick data:
- ≥ 60 trades per partition, with expectancy > 0 after cost stress in every partition;
- a pooled bootstrap CI lower bound > 0;
- beats its own ablated baseline;
- MC p95 DD ≤ 5 % at 0.25 % risk;
- no month > 50 % of net R;
- survives 250 ms delay;
- then ≥ 3 months / ≥ 50 trades of demo forward results reconciled deal-by-deal with the tester
  over the same dates.

Live trading needs separate explicit owner authorisation and is outside this project.
