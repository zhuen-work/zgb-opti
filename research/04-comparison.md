# 04 — Strategy comparison: Goldie Razor · Quantum Queen (and X) · Forex Fury

Retrieved/compiled 2026-11-01. Inputs: `01-goldie-razor.md`, `02-quantum-queen.md`,
`03-forex-fury.md`, `06-mt5-testing-and-methodology.md`, `05-source-register.md`, plus this
repo's own measured history (cited as **LEGACY-UNVERIFIED** where not re-derived, per
`docs/FRESH_RESEARCH_SPEC.md` §1 rule 2).

Labels: **[V]** vendor-reported · **[I]** independently observed · **[INF]** our inference ·
**[U]** unknown · **[M]** measured by us in this project.

## 1. Plain-English summary
- All three products are closed source. None publishes enough rules to reproduce it, and none
  has independently verifiable performance that we could access. Every performance figure we
  found is a vendor claim, often relayed by sellers of VPS hosting.
- The only thing reasonably well established is what *kind* of system each one is: a gold
  range breakout with a trend filter (Goldie Razor), a multi-strategy gold grid (Quantum Queen),
  and a low-volatility session scalper on forex majors (Forex Fury).
- Each style has a typical way of failing. Breakouts lose to false breaks and chop. Grids lose
  rarely but very heavily in strong one-way moves. Small-target scalpers are wiped out by spread
  and slippage when liquidity thins.

## 2. Comparison table
| Dimension | Goldie Razor | Quantum Queen / QQ X | Forex Fury |
|---|---|---|---|
| Main instruments | XAUUSD [V] | XAUUSD only, 2-decimal quotes [V] | GBPUSD, USDJPY, USDCHF, AUDUSD, EURUSD, USDCAD [V] |
| Timeframes | M15 (classic V2 on H1) [V] | not stated [U] | ~1 h/day window; "1h-based" set files (testimonial) [V-weak] |
| Entry logic | stop orders beyond an M15 range ± "quality filter" [V]; pre-fill counter-trade [V] | adds positions as a grid once a directional bias is set [V] | "range-based", "Only Range Trading" filter [V]; trigger not public [U] |
| Trend detection | H4 EMA 50 side filter [V] | "trend-following", strategy chosen by volatility/trend strength [V] | none described [U] |
| Market regime | range-size limits (values unknown) [V/U] | "multiple strategies" by regime [V]; mechanism [U] | low volatility only [V] |
| Stop loss | not stated [U] | basket SL not public [U] | reviewer: defaults have **no SL** [I-weak, 1 source] |
| Take profit | not stated; trailing exits [V] | basket TP not public [U] | set files Low/Med/High [V]; distances [U] |
| Trailing | 6-level "ladder" [V]; breakeven on all EAs [V] | [U] | optional trailing [V] |
| Trade sizing | not stated [U] | user risk preset; internal locked [V]; $500 min, 1:500 rec. [V] | "incremental lot size" option [V] |
| Grid / martingale exposure | not described; recovery-lot size [U] | **grid is the core** [V]; "martingale removed" in v2.0 [V via reseller] | Martingale + "Dynamic Retrace" options exist, "not used yet" on vendor accounts [V] |
| Recovery mechanisms | close loser + opposite trade [V] | grid averaging [V] | Dynamic Retrace option [V] |
| Spread sensitivity | moderate: stop orders slip at news/rollover [INF] | moderate–high: many entries, ECN/RAW required [V] | **very high**: TP small vs cost; window next to rollover [INF + arithmetic] |
| Worst-case risk | whipsaw sequences; reversal-on-reversal [INF] | **account-level loss in a sustained move**; 1 user report of 30 % DD closed externally [I-weak] | rare SL hits erase many small wins; spread spike at rollover [INF] |
| Public performance evidence | **none** | vendor: +214 % live, DD <22 %, 87.85 % backtest WR — no signal URL seen [V] | vendor-linked Myfxbook accounts (not opened: HTTP 403) [V] |
| Reproducibility | concept: medium (range + EMA + stops is standard); exact rules: none | low (locked, multi-module, grid params hidden) | low (range definition, entry, TP/SL unknown) |

## 3. Questions answered
1. **Most exposed to sustained trends: Quantum Queen's approach** (grid/averaging). A grid
   that adds against price accumulates size exactly when it is wrong. Using the hypothetical
   generic grid in `02` §8: with a 1.3× lot step, a $1k account reaches margin call after a
   $39–84 adverse move, and gold moved ≈$710 in one day on 2026-01-30 [I, news]. Goldie Razor's
   trend filter goes the other way: it is *aligned* with sustained trends and loses in reversals.
2. **Most sensitive to spread/execution: Forex Fury's approach.** Arithmetic in `03`: with a
   5-pip target and a 30-pip stop, the break-even win rate is 85.7 % with no cost, 90.0 % at a
   1.5-pip cost and 94.3 % at 3 pips. That is +2.86 percentage points per pip of cost, and the
   documented 20:00–20:59 UTC window sits next to the daily rollover spread blow-out.
3. **Most transparent logic: Goldie Razor**, but only relative to the others. The vendor names
   the building blocks (M15 range, H4 EMA 50, stop orders, ladder trail, reversal recovery) and
   they are standard enough to re-implement *as a class of system*. No exact rule is public.
4. **Worth incorporating (as our own hypotheses):** a session-anchored range with
   volatility-normalised size limits; a higher-timeframe direction filter (tested against no
   filter); failed-breakout detection used as an *exit*; trend-direction pullback entries;
   in-profit pyramiding only; low-volatility session windows behind explicit cost gates; hard
   stops on every order; strategy-level magic numbers and logs.
5. **To avoid:** martingale or any lot multiplier; averaging down without a hard aggregate cap;
   "recovery" trades sized from prior losses; trading without a stop; fixed server-hour windows
   with no DST reasoning; reading win rate without the loss tail; results from vendor backtests
   or vendor-curated signals.
6. **Complementary across regimes? Plausibly, but unproven.** In principle breakouts earn on
   expansion days, trend/pullback earns in persistent trends, and a quiet-session scalper earns
   in calm FX hours. Prior evidence from this repo argues for caution
   (LEGACY-UNVERIFIED, from the user's memory index):
   - a plain gold ORB had no durable edge once tester fills were realistic (D-06);
   - mean reversion on gold was found dead;
   - weekly/H4 time-series momentum on gold was the most robust family;
   - a combined book of uncorrelated edges improved monthly consistency.

   So diversification only helps if each sleeve has an edge on its own. This project tests
   each module independently first for exactly that reason.
7. **Three EAs or one? For validation, separate is easier.** Each module is validated
   independently either way. MSTE_v1 keeps one binary for shared risk control (account-wide
   daily/DD limits, aggregate risk, direction conflicts), but every module has its own switch,
   magic number, journal and test runs. Production can still run one instance per symbol with
   only one module enabled, which is operationally the same as three EAs plus a shared risk
   layer. Netting accounts are the strongest argument for separation (`06` §7).
8. **Evidence needed before claiming an edge:** see `docs/mste/BACKTEST-PLAN.md` §7. In short:
   - positive expectancy after added costs on chronologically separate train/validation/test
     data, all on real broker ticks;
   - a bootstrap CI for expectancy that excludes zero;
   - beating an ablated baseline, so the extra rules earn their place;
   - stability under delay and cost stress;
   - acceptable Monte-Carlo drawdown;
   - then a demo forward test reconciled deal-by-deal against the tester before *any* live
     consideration.

   The number of variants tried must be disclosed (data-snooping, `06` §8).

## 4. Weighted evaluation framework (applied to our modules in `docs/mste/RESEARCH-SUMMARY.md`)
| Criterion | Weight | Scoring rule (0–5) |
|---|---|---|
| Robustness (sign holds TRAIN→VAL→TEST, parameter neighbours) | 25 % | 5 = all positive and no cliffs; 0 = sign flips |
| Drawdown (MC p95 max DD at 0.25 % risk, worst trade in R) | 20 % | 5 = p95 ≤ 2 % and worst ≥ −1.5 R; 0 = p95 > 5 % or a gap loss > 3 R |
| Reproducibility (deterministic rules, real-tick evidence, journal reconciles) | 15 % | 5 = fully specified and real-tick tested; 0 = untestable |
| Execution sensitivity (cost and delay stress) | 15 % | 5 = expectancy positive at +80 % cost and 250 ms; 0 = negative at base |
| Risk-adjusted return (expectancy R with CI, per-trade Sharpe) | 15 % | 5 = CI lower bound > 0.1 R; 0 = point estimate ≤ 0 |
| Sample adequacy (trades per partition) | 10 % | 5 = ≥ 100 per partition; 0 = < 20 |
| Headline win rate | 0 % | deliberately unweighted |

The three commercial products cannot be scored on these criteria: there is no evidence to
score. That is itself the main finding of Phase 1.
