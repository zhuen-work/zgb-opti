# WFO_METHOD_TOURNAMENT — results and methodology decision (2026-08-30)

Spec: WFO_METHOD_TOURNAMENT_SPEC.md (v1 committed `230c987` pre-results).
Falsification + remediation: METHODOLOGY_GAUNTLET_REPORT.md. Calibration
detail: METHODOLOGY_CALIBRATION.md. All numbers below are from the
**gauntlet-corrected v2 run** (52 method-cells × 6 archetype families ×
monthly pseudo-live steps; DEV 2024-01→2025-06 for method comparison;
frozen-CONFIRM 2025-07→2026-05 evaluated once for a mechanically frozen set;
canary positive-control +523 pt/trade; 126 future-truncation self-checks per
run; Sep-01 holdout untouched).

## 1. Headline results (3m-OOS stratum, DEV, vs correct nulls)

| Cell | Composite | exp_mae | exp_nMAE | balanced_dir | vs naive exp_mae |
|---|---:|---:|---:|---:|---:|
| V1 rolling 12m/3m, plateau (R2), expectancy | **5.9** | 314 | 0.92 | 0.62 | **−377** |
| V1 rolling 18m/3m, plateau | 8.1 | 375 | 0.95 | 0.63 | −316 |
| V1 rolling 18m/3m, max-pick (R1) | 9.5 | 389 | 0.97 | 0.65 | −302 |
| V2 anchored/3m, plateau | 9.7 | 399 | 0.97 | 0.60 | −292 |
| — benchmarks — | | | | | |
| **V0 fixed-parameter @3m** | 12.0 | **363** | 0.96 | 0.56 | −328 |
| **V3 purged-CV 18m/3m** | 15.7 | 453 | 0.96 | **0.688** | −237 |
| VN naive persistence (null) | 26.0 | 691 | 1.57 | 0.53 | 0 |

Seeded block-bootstrap deltas: winner vs naive −377 (CI90 [−538, −190],
p<0.001); **winner vs fixed-V0 only −48 (CI90 [−100, −1], p=0.045
uncorrected — vanishes under any multiplicity correction)**; V3 vs naive
balanced-direction +0.163 (CI90 [0.078, 0.247], p<0.001).

## 2. What the tournament established

1. **Research windows carry real information** — every serious method beats
   naive persistence decisively on calibration. The machinery is not useless.
2. **Adaptive re-selection is nearly valueless for parameter choice** — the
   entire WFO apparatus improves prediction error over a once-chosen robust
   fixed parameter by a statistically marginal ~13%, and NO method can order
   configs within a family (rank_rho ≈ 0 everywhere; realized outcomes of
   every selection rule are statistically indistinguishable from random draws
   out of the qualifying set). Selection skill does not exist at this grid
   size and history length.
3. **The one decision-grade signal is the purged-CV sign gate** — V3
   (18m window, 5 sequential folds, 5-day embargo, median fold expectancy)
   predicts the SIGN of next-quarter edge at 0.688 DEV / 0.724 frozen-CONFIRM
   balanced accuracy, beating the 0.5 null and naive persistence with CIs
   excluding zero, surviving Bonferroni-53 (v1) and pre-registered freezing
   (v2). It is not a parameter-picker (its exp_mae is mid-pack); it is a
   deployability gate.
4. **Expectancy and PF magnitudes are unpredictable** (nMAE ≈ 1; PF bucket
   calibration non-monotone on unique events). Trade count and win rate are
   predictable. DD is order-of-magnitude only. (METHODOLOGY_CALIBRATION.md.)
5. **1m-OOS evaluation is statistically self-defeating** (realization noise
   dominates; restated per gauntlet as an evaluation-design fact).
6. **Horizon within 12–24m barely matters; rolling vs anchored barely
   matters** (deltas inside bootstrap noise). Plateau selection (R2) does no
   harm and slightly helps PF calibration; it does not make money (realized
   totals statistically indistinguishable, and shrinkage explains its MAE
   edge).
7. **Execution stress cannot reorder calibration rankings** on this panel —
   and the panel itself limits the test (4/6 families never stop out); the
   all-trades worst-case stress is published (`methodology_execution_stress.csv`).
8. **Robustness (v2 battery, `methodology_window_sensitivity.csv`)**:
   cell-level exp_mae rankings are ALIGNMENT-SENSITIVE — Spearman vs main
   0.663 (+7d anchor) / 0.744 (+14d) / 0.911 / 0.779 (start-date shifts), and
   the leading cell's rank bounces 2→13. This independently confirms the
   statistical critic: the #1 cell is noise; only the cluster's shared traits
   are stable. The V3 sign-gate is the robust survivor: balanced_dir
   0.601–0.702 across all five alignments, always top-tier, never near 0.5.
   Family generalization is imperfect for every cell (family_rank_std
   6.5–14.9) — no method wins every archetype; conclusions are panel-level.

## 3. THE DECISION — new research source of truth

**Adopted protocol ("RFG" — Robust-Fixed + Gate):**

1. **Parameter choice**: robust plateau selection over the longest available
   development window, chosen ONCE per strategy (re-examined quarterly, only
   acted on if the deployed config fails the gate below). No weekly/monthly
   re-optimization — the tournament measured its value at ~nil and the
   selection step as noise.
2. **Deployability gate (the tournament's winner)**: purged temporal CV on an
   18m trailing window — 5 sequential folds, 5-day embargo, median fold
   expectancy at Track-A costs must be > 0 — required at first deployment
   and re-checked quarterly. ~70% balanced accuracy on next-quarter sign,
   quoted with every gate decision.
3. **Predictions**: only what is predictable — trade count (±20%), win rate
   (±5 pp), monthly-DD median with ×[⅓,3] band, edge sign with error rate.
   Expectancy/PF/return point forecasts are refused by protocol.
4. **Cost model**: Track A (38 pt tester-real round trip; 01:01 session
   gate); execution risk handled by the measured cohort slippage
   distributions in stress scenarios, never by spread widening.
5. **Confirmation chain unchanged from Phase 1**: Python (parity-proven) →
   MT5 Model 4 tester proof → the ≥2026-09-01 forward holdout as the first
   live checkpoint. The RFG protocol itself gets its confirmation trial there
   — this is a condition of adoption, not an afterthought (the v2 remediation
   was designed post-v1-results; forward data is the only clean test left).

**Explicitly rejected** (evidence-based): weekly re-optimization cadence;
1m-OOS evaluation; max-performance selection as a sole rule; PF or raw-P&L
as selection metrics; CPCV at this history length (V4 mid-pack, its
15-pair machinery added nothing over V3's 5 folds); expectancy point
forecasts; single-number decay-factor projections; treating execution
stress on stop-less archetypes as evidence of robustness.

## 4. Score transparency

Composite = equal-rank mean over 7 components (exp_mae, pf_mae, tpm_mape,
wr_mae, dd_log_err, balanced_dir, complexity), per stratum, with all
components published in `wfo_tournament.csv`; rankings without the composite
(per-component) are derivable from the same file; v1 weight-sensitivity showed
the top *cluster* stable and the #1 *cell* weight-noise — accordingly the
protocol adopts the cluster's shared traits (3m evaluation, plateau, 12–18m
window) plus the independently-significant V3 gate, not a single crowned cell.

## 5. Failure conclusions accepted

The tournament is largely a negative result, and that is its value: WFO as
practiced (frequent re-optimization + performance-ranked selection +
magnitude projections) is unsupported by evidence on this instrument at this
history length. What survives is a fixed-robust-parameters discipline, a
sign-gate, and honest calibration bands.
