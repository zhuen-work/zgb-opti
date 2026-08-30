# METHODOLOGY_GAUNTLET_REPORT — 8-critic falsification of the tournament (2026-08-30)

Critics: temporal-leakage, WFO-construction, statistical, execution,
parameter-selection, calibration, meta-overfitting, reproducibility. All ran
against tournament **v1** (committed pre-remediation as `230c987` precisely so
this report's findings are auditable against frozen code). Every P0/P1 was
remediated in **v2** (engine/harness/analyzer) and the tournament re-run once.
Conclusions in WFO_METHOD_TOURNAMENT.md are v2-only.

## P0 findings (v1) → remediation

| # | Critic | Finding | v2 remediation |
|---|---|---|---|
| 1 | WFO | **V0 baseline horizon-confounded**: fielded only at 1m OOS while winners were 3m; exp_mae scales with 1/√n_oos (corr 0.57), so "WFO decisively beats fixed" was an artifact. V0@3m counterfactual landed mid-pack. | V0 fielded at 1m AND 3m, with R1- and R2-pick variants; ALL rankings horizon-stratified. Corrected result: winner beats V0@3m by only −48 exp_mae (CI90 [−100,−1], p=0.045 uncorrected) — **marginal, not decisive**. |
| 2 | Param-selection | **Rule axis degenerate**: R3 = 100% no-op clone of R1 (1170/1170 decisions); R4's ×0.8 penalty INVERTED on negative scores (9/9 verified picks worse); R5 ≈ R1 (3.2% divergence). "5 rules" were 2. | R3 dropped (untestable at 4–6-config grids — documented); R4/R5 penalties made sign-correct (`score − k·|score|`). |
| 3 | Calibration | **tpm/DD "predictability" lost to naive persistence; nulls mis-specified** (pooled instead of within-config); balanced-dir null is 0.5 not the base rate; PF >1.4 anti-calibration rested on ~20 unique events (p≈0.10). | Naive-persistence (VN) cells added as first-class benchmarks; balanced_dir vs 0.5; calibration counts unique events. Corrected: long-window stats DO beat *short-memory* persistence on every metric (exp_mae −377, CI [−538,−190]); the critic's same-config-history variant remains the recorded tighter null for tpm. |
| 4 | Meta-overfit | **Freeze discipline broken**: CONFIRM computed for all 53 cells in pass one; post-result sensitivity script hard-coded narrative cells and invented `balanced_dir` after results; composite ≠ spec; complexity weights invented at analysis time. | v2 analyzer: CONFIRM computed ONLY for a mechanically frozen set (DEV-top-3 + pre-registered benchmarks incl. V3), written to `methodology_confirm_frozen.csv`; other cells' CONFIRM never emitted. `balanced_dir` promoted into the spec'd component list openly as a gauntlet addition; v1 CONFIRM claims struck. |

## P1 findings (v1) → remediation

- **Leakage critic: entry-bar ATR lookahead** — stop width used `atr[i]`
  embedding the entry bar's own range (~73% of A_trend N30's "edge"; stop
  counts ±10–15%). → `atr[i−1]`; engine re-run (A_trend −66.5→−73.4 mean,
  B/D/E/F byte-identical, exactly as predicted).
- **Execution critic: stress model unfalsifiable** — slippage on stops only
  reached ~10% of trades (4/6 families have zero stop exits); flip rates
  vacuous. → v2 stress = all-trades slippage (worst case). The critic's own
  harsher rerun already showed rankings invariant (ρ≥0.9988) — stress cannot
  reorder calibration rankings, and that is now stated as a *limitation of
  the archetype panel*, not a robustness victory.
- **Statistical critic: 3m-beats-1m is variance mechanics** (n_oos tercile
  |err| 673→174→139); winner-cell identity is weight noise; every v1 CONFIRM
  distinction outside a frozen set struck. → stratified rankings; block
  bootstrap (seeded, 3-step circular blocks) replacing the iid bootstrap;
  "3m vs 1m" restated as an evaluation-noise fact, not a method result.
- **WFO critic: 44% of 24m-window DEV steps silently truncated; pred_dd
  spec-noncompliant (full-window DD vs 1–3m OOS DD)** → effective-window
  gate (>5% truncation ⇒ step skipped), effective-month divisors, monthly-DD
  prediction vs max-monthly-OOS-DD realization (horizon-matched).
- **Repro critic: unseeded bootstrap made a published number nondeterministic;
  no write staging.** → seeded (20260830); temp-file+rename writes.
- **Harness tautological assert** → replaced by a deterministic-sample
  future-truncation invariance self-check (126 selections re-verified per run
  against physically truncated data; one false-positive on fixed-pick cells
  found and scoped during bring-up).

## What survived every attack (both versions)

- **Temporal architecture**: single-pass trade cache + slicing; 378-selection
  future-truncation test, 216 train-slice purity checks, canary quarantine —
  zero violations. Canary +523 pt/trade OOS (positive control).
- **Byte-level reproducibility** of engine, harness, and CSVs (independent
  cell recomputed to full precision).
- **V3 purged-CV directional edge**: v1 DEV +0.266 vs V0 with Bonferroni-53
  CI excluding zero; v2 (post-ATR-fix, vs correct nulls): DEV balanced_dir
  0.688 (best), +0.163 vs naive persistence (CI90 [0.078, 0.247], p<0.001),
  **frozen-CONFIRM 0.724 — best of the frozen set** — now earned under the
  pre-registration discipline it lacked in v1.
- **No selection rule orders configs** (rank_rho ≈ 0 in v1 and v2); random
  draws from the qualifying set match every rule's realized outcomes.
- **Churn-hurts does NOT replicate** at monthly cadence on these archetypes
  (changed-pick steps realized better, p=0.026) — the legacy rotation-churn
  result is regime/architecture-specific, not universal.
- Alignment/start-date battery (v2, post-fix): V3 balanced_dir 0.601–0.702
  across all five alignments (robust); cell-level exp_mae rank Spearman vs
  main only 0.663–0.911 — cell identity confirmed alignment-sensitive, so the
  adopted protocol deliberately uses cluster traits + the gate, never a
  crowned cell.

## Residual P2 register (open, documented)

- Six archetype families on one instrument, 41 months of M15 — family
  generalization is measured (family_rank_std published) but narrow.
- DEV/CONFIRM boundary regime asymmetry (CONFIRM = the wild 2025H2–2026 era;
  exp_mae ×3–4 there for everyone).
- The v2 remediation itself was designed after seeing v1 results — v2's
  winner therefore still requires the ≥2026-09-01 forward holdout to confirm
  (explicitly scheduled as the next phase's first checkpoint; the holdout
  remains untouched).
- Overlapping 3m OOS windows: block bootstrap mitigates; effective N ≈ 10/18
  DEV steps.

**Verdict: the tournament's v1 cell-level story was demolished and rebuilt;
what remains standing after remediation — marginal WFO-vs-fixed calibration
gains, zero config-ordering power, unpredictable expectancy/PF magnitudes,
predictable trade-count/WR, and a real, twice-confirmed purged-CV directional
gate — is the evidence base for the methodology decision.**
