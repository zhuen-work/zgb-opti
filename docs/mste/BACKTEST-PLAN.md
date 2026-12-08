# MSTE_v1 — BACKTEST PLAN (pre-registered)

Version 1.0 · written 2026-11-01 **before any partition result was computed**.
Only the plumbing smoke runs (2026-03-02→03-13 XAUUSD, 2026-03-02→03-27 EURUSD, and the eight
functional-test runs on the same XAUUSD window) had been executed when this was frozen. They are
inside VAL and are disclosed as a known, minor contamination of VAL (19 trades seen, all in
the first two weeks of March 2026).

## 1. Evidence hierarchy (repo D-01)
MT5 tester on real broker ticks → (lower) MT5 tester 1-minute OHLC → never Python execution.
Python (`scripts/mste_analyze.py`) only **aggregates the EA's own trade journal**; it does not
simulate fills.

## 2. Data actually available (measured 2026-11-01, tester probe)
| Symbol | Real ticks from (broker-served) | Bars from | Note |
|---|---|---|---|
| XAUUSD (sim acct 18912087, VantageMarkets-Live 3) | **2024-10-16** | M1 2008 | Before 2024-10-16 the tester silently uses generated ticks ("every tick generation used") |
| EURUSD | 2024-10-02 | 2022+ | |
| GBPUSD, USDJPY | assumed similar — verified per run from the tester log line `real ticks begin from` | | |

No data ≥ **2026-09-01** is used (sealed holdout, D-02): `run_tester.ps1` refuses such a `ToDate`,
the EA stops itself at `InpTesterSeal`, and `mste_analyze.py` aborts on any trade at/after the seal.

## 3. Partitions (chronological; by position open time)
| Name | Window | Model | Purpose |
|---|---|---|---|
| TRAIN | 2024-10-21 → 2025-09-30 | 4 real ticks | the only data any parameter/variant decision may use |
| VAL | 2025-10-01 → 2026-03-31 | 4 real ticks | first out-of-sample check of the TRAIN decision |
| TEST | 2026-04-01 → 2026-08-28 | 4 real ticks | untouched final check; looked at once, after decisions are frozen in `research/eas/MSTE_v1/results/DECISION_LOG.md` |
| EXT | 2020-01-06 → 2024-10-15 | 1 (M1 OHLC) | XAUUSD regime coverage (2020 COVID, 2022 hikes). Lower fidelity → **sign check only**. Not run for module C (pip-scale scalping is overstated in M1 OHLC, research/06). |

## 4. Fixed run settings
Deposit **$100,000** (at $10,000 the 0.01-lot minimum makes 0.25 % risk on gold impossible —
smoke-run finding; R-multiples are deposit-invariant), leverage 1:500, hedging account, broker
spread from tick history, commission as charged by the tester account (observed: 0), swaps on.
Risk 0.25 %/trade; daily 1 %; total DD halt 5 % — the halt is **disabled for research runs**
(`InpTotalDDPct=100`, `InpDailyLossPct=100`) so that the full trade distribution is observed;
the guards are exercised separately in the functional tests. Forex runs: `InpMaxLotsPerTrade=20`
so the 1-lot demo cap does not distort sizing.

## 5. Runs
Independent module runs first (one module enabled per run), then the combined book.

| ID | Module | Symbols | Variant |
|---|---|---|---|
| A-main | A | XAUUSD | defaults (mode 1 close-confirm) |
| A-abl-plain | A | XAUUSD | `TrendFilter=false, UseRangeFilter=false` (plain session-range breakout baseline) |
| A-mode0 / A-mode2 | A | XAUUSD | stop-order / retest entry (the "immediate vs retest" question) |
| B-main | B | XAUUSD | defaults |
| B-abl-nopb | B | XAUUSD | `RequirePullback=false` (enter on any trigger bar in an H4 trend) |
| B-pyr | B | XAUUSD | pyramid ON (experimental) |
| C-main | C | EURUSD, GBPUSD, USDJPY | defaults |
| C-abl-nogate | C | same | cost & regime gates off (`MinRewardCost=0, SpreadVsMedian=99, MaxBWPct=1, MaxADX=100`) |
| stress-delay | best of A/B/C | — | tester `ExecutionMode=250` (250 ms delay) |
| combined | A+B on XAUUSD | — | portfolio interaction (aggregate-risk and direction-conflict rules active) |

Cost stress (analysis-side, per trade, converted to R with that trade's stop distance):
XAUUSD +0.20 (20 pt, ≈ +80 % of the median 24-pt spread), EURUSD/GBPUSD +0.00005 (0.5 pip),
USDJPY +0.005 (0.5 pip).

Parameter sensitivity: a one-at-a-time ±1-step perturbation of 3 key parameters per module on
**TRAIN only** (A: `BufferATR`, `RR`, `MaxRangeD1`; B: `MinADX`, `TrailATR`, `TP_R`;
C: `MaxBWPct`, `SL_ATR`, `MinRewardCost`). Defaults stay unless a neighbour flips the sign of
TRAIN expectancy (a "cliff"); a cliff is reported as fragility, not fixed by re-selection.

## 6. Metrics (all from the EA journal unless stated)
Trades, net $ and R, PF, win rate (Wilson 95 % CI), expectancy R (bootstrap 95 % CI, seed
20261101), average win/loss R, max balance DD (R), **max equity DD (tester report)**, recovery
factor, longest losing streak, per-trade Sharpe annualised, t-stat, Monte-Carlo (10,000 resampled
sequences) p50/p95 max DD % at 0.25 % risk and P(loss), exit-reason mix, expectancy by regime
label at entry (the regime classifier's predictive-value test), concentration (largest month's
share of net R).

## 7. Pre-registered verdict rules (per module)
**GO (for supervised demo forward test)** requires ALL of:
1. TRAIN ≥ 60 trades and expectancy > 0 **after** cost stress.
2. VAL expectancy > 0 and PF ≥ 1.10 at base cost.
3. TEST expectancy > 0 and PF ≥ 1.05 at base cost.
4. TRAIN+VAL+TEST pooled: bootstrap 95 % CI lower bound of expectancy **> 0**.
5. Beats its ablated baseline on TRAIN+VAL expectancy (else the added rules are unjustified).
6. MC p95 max DD ≤ 5 % at 0.25 % risk; no single month > 50 % of net R.
7. EXT (gold only) expectancy sign ≥ 0 (informational, M1-OHLC).
8. 250 ms delay stress keeps expectancy > 0 (A and C only — they enter on fast moves / thin edges).

**CONDITIONAL GO**: 1–3 hold with positive point estimates but 4 fails (CI includes 0) or one
of 5–8 fails mildly → demo forward test allowed only as an *evidence-gathering* exercise with
stated kill criteria; no claim of an edge.

**NO-GO**: any of 1–3 fails. The module is not demo-deployed; findings are recorded.

A positive result on 2024-10 → 2026-08 gold must also be read against the regime: gold roughly
doubled in this window. Long-biased trend rules benefit mechanically; the B baseline comparison
and short-side split are mandatory context.

## 8. What this plan cannot establish
Live-vs-tester execution equivalence (repo D-01: the tester is never assumed equal to live);
behaviour on other brokers; news-filter value (no calendar in tester); restart/reconnect
behaviour (not testable in the tester — code review only); netting accounts (account is hedging).

## 9. Disclosures added after the independent verifier (2026-11-01)
- A killed partial TRAIN-window run of module A (`output/mste/A_train`, 66 trades) existed when
  this plan was saved; it was not listed above. Its trades equal A_main's over the same span.
- "PF" in §6–§7 is computed on **R-multiples** (`scripts/mste_analyze.py`, fixed before any
  result). Money-based PF can differ (B VAL: 1.114 money vs 1.085 R) and is reported alongside.
- Full-window tester aggregates (final balance, equity DD) were visible to the lead before the
  TRAIN/VAL decisions; the analyser now withholds them until TEST is revealed.
