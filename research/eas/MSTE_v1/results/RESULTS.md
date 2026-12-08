# MSTE_v1 — backtest results (MT5 tester, Vantage, 2026-11-01)

All numbers are **measurements** from the EA's own trade journals (`output/mste/<tag>/`), aggregated
by `scripts/mste_analyze.py` (C pooled by `output/mste/analysis/c_train.py`). Deposit $100k,
0.25 % risk per trade, DD/daily halts disabled for research runs (BACKTEST-PLAN §4). Real-tick
coverage ≈ 94.7 % of minutes (DATA_AVAILABILITY). **Expectancy and PF are in R after the cost
stress** (XAU +0.20, EU/GU +0.5 pip, UJ +0.5 pip) unless marked "base". EA build v1.00/1.01 for the
research queue (behaviourally identical to v1.02: regression journals byte-identical).

## 1. Verdicts (pre-registered rules, BACKTEST-PLAN §7)
| Module | Verdict | Deciding evidence |
|---|---|---|
| A Gold Range Breakout | **NO-GO** | Rule 1: TRAIN −0.028 R (n 97). VAL −0.244 R. EXT 2020–24 −0.133 R (t −3.8). The sign flips between partitions. |
| B Gold Trend/Pullback | **NO-GO (borderline)** | Rule 2: VAL PF 1.074 (base 1.085) < 1.10 on R; money-PF is 1.114, so the PF rule alone is definition-sensitive. It **also fails rule 5** under any definition: the no-pullback baseline beats it (TRAIN+VAL +0.057 vs +0.040 R). It also fails rule 4 (every CI includes 0) and rule 6 (one month > 100 % of net R in each partition; MC p95 6.2 % on TRAIN). EXT 2020–24 +0.012 R (t 0.2). |
| C Low-Vol Session Scalper | **NO-GO** | Rule 1: pooled TRAIN −0.261 R (n 189, **t −4.0**). Negative on every pair and every partition except GBPUSD TEST. |

**Overall: NO-GO.** No module shows evidence of a statistical edge after realistic costs. No
module is recommended for demo forward testing as an edge trial.

## 2. Per-module, per-partition (after cost stress)
| Run | Part. | n | Net R | E[R] | 95 % CI | PF | WR | avg W / L (R) | max DD R | worst R | LL streak | MC p95 DD % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A main | TRAIN | 97 | −2.71 | −0.028 | −0.20…+0.15 | 0.92 | 33 % | 0.99 / −0.53 | 7.2 | −1.49 | 6 | 5.1 |
| A main | VAL | 34 | −8.31 | −0.244 | −0.48…+0.03 | 0.42 | 18 % | 0.99 / −0.51 | 9.3 | −1.09 | 12 | 3.9 |
| A main | TEST | 42 | +3.18 | +0.076 | −0.15…+0.33 | 1.34 | 33 % | 0.89 / −0.33 | 3.1 | −1.03 | 5 | 1.9 |
| B main | TRAIN | 109 | +4.48 | +0.041 | −0.19…+0.30 | 1.08 | 44 % | 1.21 / −0.88 | 11.6 | −1.23 | 6 | 6.2 |
| B main | VAL | 53 | +2.03 | +0.038 | −0.31…+0.42 | 1.07 | 40 % | 1.41 / −0.86 | 7.9 | −1.14 | 5 | 4.5 |
| B main | TEST | 55 | +3.10 | +0.056 | −0.32…+0.47 | 1.10 | 38 % | 1.59 / −0.89 | 9.4 | −1.83 | 4 | 4.8 |
| C pooled | TRAIN | 189 | −49.3 | −0.261 | −0.39…−0.14 | 0.54 | 40 % | — | — | −1.17 | — | 17.7 |
| C pooled | VAL | 87 | −29.9 | −0.344 | −0.52…−0.16 | 0.42 | 34 % | — | — | −1.20 | — | 10.9 |
| C pooled | TEST | 52 | −5.52 | −0.106 | −0.35…+0.13 | 0.78 | 48 % | — | — | −1.20 | — | 4.6 |

Full-window tester report (whole 2024-10-21 → 2026-08-28 run, base cost): A max equity DD
3.05 %, balance DD 2.96 %, final $98,757. B equity DD 2.91 %, final $102,698. C final: EU
$95,173, GU $96,318, UJ $92,817. Trade counts: A ≈ 95/yr, B ≈ 118/yr, C ≈ 59/yr per pair.
Commission 0 and swaps charged by the tester account; exposure was ≤ 1 position per module
(B pyramid ≤ 2).

## 3. Ablations and variants (after cost; informational — not eligible for promotion)
| Run | TRAIN E[R] (n) | VAL E[R] (n) | TEST E[R] (n) | Reading |
|---|---|---|---|---|
| A plain (no trend, no range filter) | −0.047 (174) | −0.141 (70) | −0.011 (72) | Filters do not reliably help (better in TRAIN, worse in VAL) |
| A mode 0 stop orders (immediate) | **+0.081** (120) | −0.159 (56) | +0.027 (50) | Best TRAIN, reverses in VAL: overfit-looking |
| A mode 2 retest limit | −0.087 (69) | −0.130 (24) | +0.025 (30) | Retest is not better |
| B no-pullback baseline | +0.028 (151) | +0.113 (77) | +0.144 (65) | Beats B: the pullback rule adds nothing; B's result is trend beta |
| B pyramid (in-profit adds) | +0.026 (121) | +0.105 (58) | −0.011 (65) | No improvement; higher DD tail (MC p95 7.0 %) |
| C no gates (cost + regime off) | −0.204 (721) | −0.231 (361) | −0.249 (273) | Gates cut trade count ~75 % but not the per-trade loss: the entry has no edge |
| A EXT 2020–24 (M1 OHLC*) | −0.133 (577) | | | Significantly negative (t −3.8) |
| B EXT 2020–24 (M1 OHLC*) | +0.012 (486) | | | Zero outside the 2024–26 gold bull run |

\* EXT runs: the tester generated ~763k ticks for ~113k M15 bars, i.e. M1 history is largely absent
for 2020–24 and ticks came from coarser bars. Treat as a sign check only.

## 4. Regime classifier — predictive value
Expectancy by regime label at entry (all partitions) differs by less than about one standard
error in every module (e.g. A TREND_UP −0.13 ± 0.11 R vs RANGE +0.03 ± 0.16 R; C VOL_HIGH
−0.52 ± 0.13 R vs VOL_NORM −0.15 ± 0.06 R, all negative). **No demonstrated predictive value.**
Using the labels as gates would be curve-fitting on these samples.

## 5. Questions the user asked, answered by the evidence
- *Immediate breakout vs retest?* Neither is robust. Immediate stop entry looked best on TRAIN
  and failed on VAL.
- *Does the bounded multi-entry (pyramid) add value?* No.
- *Do ATR/ADX/EMA/bandwidth filters add predictive value?* Not measurably (§3 ablations, §4).
- *Can a low-vol scalper's cost gate turn the idea positive?* No. It reduces activity, not the
  per-trade loss.
- *Frequent small wins with rare catastrophic loss?* Not present in these designs (worst trade
  −1.83 R; hard stops on every order, no grid). The catastrophic-tail pattern belongs to
  grid/martingale systems, which were deliberately not built (research/02 §8).
