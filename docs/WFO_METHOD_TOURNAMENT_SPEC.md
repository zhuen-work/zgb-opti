# WFO_METHOD_TOURNAMENT_SPEC — v1.0 (2026-08-30)

Objective: determine which research/model-selection methodology most accurately
predicts the next unseen XAUUSD period. We are backtesting the RESEARCH
PROCESS, not hunting a strategy. Winner becomes the research protocol for
later EA discovery. Holdout (≥2026-09-01) untouched; guard fail-closed.

## 1. Usable history (measured, drives all horizons)

| Series | Range | Verdict |
|---|---|---|
| M15 bars | 2023-01 → 2026-05 (41 full months) | PRIMARY tournament series |
| H4 bars | 2018-01 → 2026-06-05 | slow-trend family only |
| M1/ticks | 2026-01/02 → 08-14 | too short for 12–24m horizons — NOT used |

Consequences (honest constraints):
- 12m/18m train horizons feasible; 24m only with a shortened step count;
  36m infeasible on M15 — **not forced**.
- OOS horizons 1m and 3m; 6m infeasible (too few steps) — not forced.
- All timestamps stay in the stored server clock end-to-end (audit invariant).

## 2. Meta-overfitting split (critical)

Pseudo-live decision dates (M15 families):
- **DEV**: 2024-01 → 2025-06 (18 monthly steps) — used to compare/tune methods.
- **CONFIRM**: 2025-07 → 2026-05 (11 monthly steps) — frozen top methods only,
  evaluated once. Not used for any method-design decision.
- Final Sep-01 holdout: untouched by this entire phase.
Limitation: 3m-OOS variants have ~6 DEV / ~3 CONFIRM steps — directional
evidence only, stated wherever reported.

## 3. Strategy archetypes (test vehicles, NOT production candidates)

Deterministic, causal, low-param, bar-close logic, next-bar-open fills,
single position per config. No previous winner privileged; no rescue filters.

| Family | TF | Rule | Grid | n |
|---|---|---|---|---|
| A slow trend | H4 | TSMOM sign(c−c[N]), flip-or-ATR-stop | N∈{30,60,120} × stop∈{3,5}×ATR14 | 6 |
| B momentum | M15 | SMA cross, flip only | fast∈{20,50} × slow∈{100,200} | 4 |
| C range breakout | M15 | Donchian close beyond N-bar extreme, ATR-stop 3 | N∈{24,48,96,192} | 4 |
| D mean reversion | M15 | z=(c−SMA_L)/σ_L; enter |z|>zt, exit z→0 or 96-bar timeout | L∈{48,96} × zt∈{1.5,2.5} | 4 |
| E vol expansion | M15 | bar range>k×ATR14 → dir=sign(c−o), hold H bars | k∈{1.5,2.5} × H∈{16,48} | 4 |
| F session effect | M15 | at hour h enter dir=sign(24h momentum), hold H bars | h∈{8,15} × H∈{16,32} | 4 |
| X leakage canary | M15 | sign(close[t+1]−close[t]) — deliberate lookahead | 1 | 1 |

26 real configs + 1 canary. The canary is a harness positive-control: it must
show absurd OOS profits (proving the slicer preserves alignment and would
expose lookahead) and is excluded from all methodology scoring.

## 4. Execution model

- **Track A (historical)**: next-bar-open fills; ATR stops intrabar (gap-through
  fills at open, worse); round-trip cost = **38 pt** (measured tester-real
  spread: API 24 + 2×7 markup); session gate: no entries in the 01:00 server
  minute; PnL in points.
- **Track B (live-realistic stress)**: Track A + empirical slippage added to
  STOP exits only (measured mechanism), at {17 p50, 38 p75, 74 p90, 117 p95} pt
  from the strategy-relevant cohorts (FB + DT818-era). The 6,610 pt legacy
  tail is excluded (different EA behavior; documented). Spread is NOT widened
  further (measured rule: slippage ≠ spread).

## 5. Trade-record architecture (leakage-safe by construction)

Every config is simulated ONCE over full pre-holdout history with fixed
parameters (no data-dependent fitting inside simulation; signals strictly
causal). All methodology variants then operate purely by temporal slicing of
the trade records: train-window scores use only trades with entry AND exit
inside the window (implicit purge of boundary-spanning holds); OOS realization
uses trades entered in the OOS window. Selection at decision date T can
therefore only see trades closed ≤ T.

## 6. Candidate methodology matrix

Validation methods (M15 families; A-family analogues on H4):
- **V0 fixed-parameter baseline**: parameters chosen once on 2023 data
  (pre-DEV), held forever. The bar every WFO must clear.
- **V1 rolling WF**: (train,OOS) ∈ {(12m,1m),(12m,3m),(18m,1m),(18m,3m),(24m,3m)}
- **V2 anchored/expanding WF**: anchor 2023-01, OOS ∈ {1m,3m}
- **V3 purged temporal CV selection**: within an 18m train window, 5 sequential
  folds, 5-day embargo; select by median fold expectancy; OOS 3m
- **V4 CPCV-lite selection**: 6 monthly-block groups in the 18m window, all
  C(6,2)=15 test pairs, 5-day embargo; select by mean path expectancy; OOS 3m.
  (Full CPCV judged unreliable at this history length — used only as a
  selection scorer, and this limitation is recorded.)
- **V5 fixed dev/val split**: first 70% train / last 30% validate inside an
  18m window; select on validation; OOS 3m

Parameter-selection rules (crossed with V1–V5; V0 has its own):
R1 max-performance · R2 robust plateau (best 1-step neighborhood mean) ·
R3 centroid/median of top quartile · R4 edge-penalized (grid-boundary configs
penalized 20% — measured boundary-risk prior, tested not assumed).

Selection objectives: S1 expectancy/trade · S2 PF · S3 return/maxDD.
Raw P&L alone is never the tournament criterion.

## 7. Predictions, realization, calibration

At every step each method-cell predicts for the next OOS window: expectancy/
trade, PF, trades/month, win rate, monthly DD (median of train monthly DDs).
Realized = same stats on OOS trades. Metrics: expectancy translation error,
PF error, trade-count MAPE, WR error, DD forecast ratio, directional hit rate
(predicted-positive stays positive), rank stability (Spearman of train scores
vs OOS results across each family's configs — selection power independent of
the pick), selection regret (diagnostic only). Calibration tables by predicted-
PF bucket {<1, 1–1.2, 1.2–1.4, >1.4}.

## 8. Robustness batteries

- Window alignment: month-anchor shifted by +7/+14 days; do conclusions move?
- Start date: pseudo-live restarted at 3 different permissible first steps.
- Execution stress: Track B at 4 slippage levels — ranking changes, selection
  changes, expectancy sign flips.
- Execution-sensitivity penalty as a CANDIDATE rule (R5: score × stop-size/
  (stop-size+2×slip_p75)) — measured, not assumed to help.
- Multiple-testing: total method-cells counted; winner chosen on DEV, top-3
  frozen, CONFIRM evaluated once; a step-resampling bootstrap estimates how
  often the DEV winner's margin arises among best-of-N under the null.

## 9. Tournament score (transparent)

Component table always published: expectancy calibration, PF calibration, DD
calibration, trade-count calibration, directional hit rate, rank stability,
window stability, execution robustness, family generalization (score computed
per family, dispersion reported), complexity (# of moving parts, lower
better). Composite = equal weights by default, with weight-sensitivity sweep;
rankings shown with and without composite. Failure conclusions (WFO adds no
value; fixed baseline wins; only trade count predictable; …) are acceptable.

## 10. MVP gate before full run

Harness must pass: canary shows massive OOS profit (alignment proof); zero
trades cross a train boundary in any train score; identical rerun determinism;
a spot-check method-cell recomputed by hand. Then critic gauntlet on the
harness + results; P0/P1 remediated before methodology selection.
