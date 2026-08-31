# EA_DISCOVERY_GAUNTLET — critic findings and rulings (2026-08-31)

Four consolidated critics covered the eight mandated roles (market-hypothesis
+ data-mining; parameter + temporal; execution + MQL5; RFG-compliance +
reproducibility). Two ran to completion as agents; two were interrupted by a
session limit after reporting byte-identical reproduction and partial
execution findings, and their remaining decisive checks were completed
directly and are recorded below. No P0 finding was left unaddressed; the
anti-rescue rule was applied — failures became REJECTIONS, not filters.

## P0 findings

1. **[Mining] PDC is not an independent edge.** 62% of UEP events lie within
   16 bars of a PDC event; 300/433 PDC event-days are UEP days. PDC's
   UEP-exclusive component: **−284 pt (const-null) / −313 pt (month-null),
   CI90 [−522, −114] — significantly negative.** The PDH level per se
   contributes nothing; the extension was measured twice. Running PDC beside
   UEP double-counts one exposure and adds an anti-edge cohort.
   → **PDC_v1 REJECTED.**
2. **[Temporal] DLR''s gate PASS is a fold-boundary + embargo artifact.**
   Calendar-2026: −8,641 pts (mean −332/trade); Dec-2025 alone = 43% of
   lifetime PnL; deepest 3m block −17,363 = 63% of lifetime total; negative
   in 2/4 leave-one-year-out tests. [Mining] adds: month-matched placebo
   p=0.64; the selected variant (k3.0/h8/noPDL) appears in NO falsified or
   gate-screened configuration (selection drift), and the engine''s causal-ATR
   fix silently doubled the traded event set vs the falsified definition.
   → **DLR_v1 REJECTED.**

## P1 findings

- **[Mining] UEP''s "most year-consistent" framing was a null artifact**: under
  a month-matched null, per-year excess = {2023 +18, 2024 +114, 2025 −38,
  2026 +2322}; excl-2026 CI90 [−52, +150]. UEP survives the trend-null and —
  uniquely — a best-of-100 multiple-testing null (+249 vs q95 +228), but it
  is a regime-timing effect, not stable structure. Research brief §1 wording
  corrected in the discovery report; deployment framing changed accordingly.
- **[Temporal] Plateau selection degenerated to max-selection for UEP/DLR**
  (selected = grid max; ≤8 axis-neighbors on 4-dim grids). PDC''s selection
  was the only genuine plateau override. PROTOCOL-REVIEW item (not changed
  this phase).
- **[Temporal] The frozen gate''s 5-day embargo deleted only losses** across
  all three EAs (−30.4k pts total); in a no-split sign-gate the embargo has
  no leakage function. Gates still PASS without embargo (DLR 280.7, PDC
  556.1, UEP 445.9 medians) so no verdict changed, but this is a frozen-
  protocol defect to raise at the next protocol review.
- **[Execution, completed directly] UEP entry bars are fast bars**: entry-bar
  first-minute adverse range p50 227 / p95 684 pt (n=33, M1 era). Immediate
  fills (measured live entry accuracy 7–10 pt) are fine and all standard
  stress scenarios survive; a pathological 60-second fill delay would consume
  the edge at p50 and flip it at p95 — recorded as a bound in
  ea_execution_stress.csv. Shadow-phase requirement: fill-latency monitoring.

## P2/P3 findings

- All three parity price-flags classified: single gap-through-stop fills
  (92–109 pt past the level), tester feed-content class, exit reasons agree —
  matches Phase-0/1 slippage evidence. Not defects.
- H01/H04 falsification CIs spanned zero yet advanced to the shortlist — the
  CI was informational, not binding; recorded (the gate then failed them
  anyway via the critics).
- Week-level concentration is the honest metric (UEP top-5 weeks = 74% of
  excess) — per-event top-5 share understates it; comparison doc uses both.
- Multiple-testing ledger undercounted (30 → **238** variants); corrected.
- Production EAs default to ledger-off (no retcode audit trail) — shadow
  deployment must run with InpLedgerTag set. P2, operational.
- The RFG gate window (last 18m) sits entirely inside the vol regime — a PASS
  cannot certify regime robustness by construction. Framing adopted.

## Compliance and reproducibility (completed directly after interruption)

- Fresh scripts: zero holdout-date references; every data load guarded
  (enforce_frame); M15 data ends 2026-06-05. Holdout untouched. ✔
- Artifacts reproduced byte-identically (agent-verified before interruption);
  parity re-verified end-to-end after the PDC fix (72/72, zero extra).
- PDC spec-v1.1 amendment ruled a LEGITIMATE parity fix, not a rescue: the
  ambiguity was found by the parity差 (an extra EA trade), the Python trade
  set was untouched, and the removed trade was a −15.7 pt loser (trivial,
  and in the honest direction). Moot after PDC''s rejection.
- DLR''s selection drift ruled WITHIN the pre-registered coarse grid (the grid
  was in the spec before surfaces ran) but the mining critic''s placebo result
  stands regardless — grid legality does not rescue a placebo-level edge.

## Rulings

| EA | Ruling | Basis |
|---|---|---|
| UEP_v1 | **FORWARD_CONFIRMATION_CANDIDATE** (regime-framed) | survives trend-null, best-of-100 mining null, all standard stress, 25/25 parity; sized to 2023-25 base expectancy; quarterly gate = kill-switch |
| DLR_v1 | **REJECTED** | placebo-indistinguishable; gate artifact; selection drift; 2026-negative |
| PDC_v1 | **REJECTED** | not independent of UEP; exclusive component significantly negative |
