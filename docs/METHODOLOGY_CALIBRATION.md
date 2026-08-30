# METHODOLOGY_CALIBRATION — what research numbers actually predict (2026-08-30)

Source: corrected tournament v2 (`steps_main2.csv`, 52 cells × 6 families;
DEV 2024-01→2025-06, frozen-CONFIRM 2025-07→2026-05). Full machine outputs:
`output/fresh_research/methodology_{calibration,predictions,realized}.csv`,
`wfo_tournament.csv`, `methodology_confirm_frozen.csv`. All costs Track A
(38 pt tester-real); nulls per the gauntlet (0.5 for balanced direction;
naive persistence cells for point estimates).

## The predictability ladder (the core deliverable)

| Quantity | Verdict | Evidence (best cells vs nulls) |
|---|---|---|
| **Trade count** | PREDICTABLE | tpm MAPE 0.11–0.15 vs naive-persistence 0.32; mostly mechanical config property, but long-window stats still beat short memory ~2.5× |
| **Win rate** | PREDICTABLE (modestly) | wr MAE 0.05 vs naive 0.088; band ±5pp is honest |
| **Direction of edge (sign of next-quarter expectancy)** | PARTIALLY PREDICTABLE — the only *decision-grade* signal | V3 purged-CV balanced accuracy **0.688 DEV / 0.724 frozen-CONFIRM** vs 0.5 null; +0.163 over naive persistence (CI90 [0.078, 0.247], p<0.001, seeded block bootstrap); survived Bonferroni-53 in v1 and pre-registered freezing in v2 |
| **Drawdown** | ORDER-OF-MAGNITUDE ONLY | monthly-DD log-error ~0.8–1.1 even after horizon-matching → realized monthly DD within ×⅓…×3 of predicted; never treat a DD forecast as a bound |
| **Expectancy magnitude** | NOT PREDICTABLE | normalized MAE 0.92–1.02 for every method in both periods — no better than guessing the scale; do not publish point forecasts of $/trade |
| **Profit factor** | NOT PREDICTABLE | PF MAE ~0.3–0.5; unique-event bucket calibration NON-monotone (P(real PF>1) by predicted bucket: 0.44 / 0.53 / 0.38 / 0.57, n=235/123/60/60) — a predicted PF carries no usable information at this history length |

## Calibration statements a projection is allowed to make (the new rules)

1. Trade count: predicted ±20%.
2. Win rate: predicted ±5 pp.
3. Edge sign for the next quarter: from the purged-CV gate, with ~70% balanced
   accuracy — quote the error rate with it.
4. Monthly DD: median-of-train-monthly-DDs × [⅓, 3] band.
5. Expectancy/PF/return magnitude: **refused**. Projections state ranges from
   the realized dispersion of comparable periods, never model point estimates.
6. Regime scaling: prediction errors grew ×3–4 in the 2025H2–2026 volatility
   regime for every method — all bands are regime-conditional and must widen
   with realized volatility.

This item-by-item honesty replaces the legacy single-number "forward
projection with decay factor" practice: the tournament shows exactly which
components of such a projection were ever predictable (count, WR, sign) and
which never were (the dollar number itself).

## Prediction-machinery value (vs doing nothing)

- Long-window training statistics beat short-memory persistence on every
  metric (exp_mae 314 vs 691; CI90 excludes 0) — research windows DO add
  information over "copy last quarter".
- They beat a robust FIXED pick's trailing statistics only marginally
  (−48 exp_mae, p=0.045 uncorrected, vanishing under multiplicity) — adaptive
  re-selection is nearly valueless for parameter choice.
- No method orders configs within a family (rank_rho ≈ 0; random-draw
  equivalence): selection SKILL does not exist at this grid/history size —
  robustness of the config SET, not cleverness of the pick, carries the value.

## Frozen-CONFIRM table (only legitimately confirmable cells)

| Cell | Reason frozen | CONFIRM exp_nMAE | CONFIRM balanced_dir |
|---|---|---|---|
| V3 purged-CV 18m/3m | pre-registered directional candidate | **0.979** | **0.724** |
| V0 fixed @3m | baseline | 0.980 | 0.717 |
| V1 12m/3m R2 | DEV top-3 | 1.004 | 0.659 |
| V1 18m/3m R2 | DEV top-3 | 1.017 | 0.668 |
| V1 18m/3m R1 | DEV top-3 | 1.010 | 0.675 |
| VN persistence 12m/3m | null | 1.581 | 0.538 |
| VN persistence fixed | null | 1.368 | 0.624 |

Reading: in the confirmation regime everyone's magnitude error is ~100% of
scale (unpredictability confirmed); direction holds up for V3 and, notably,
for the fixed baseline. Realized-money column (diagnostic only): V3 +490
pt/trade CONFIRM — the only frozen cell strongly positive — recorded, not
selected on.
