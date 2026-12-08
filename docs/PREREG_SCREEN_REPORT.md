# PREREG_SCREEN_REPORT — CFX-XAU-v1.0.0-screen (2026-08-16)

Owner-authorized execution of the frozen pre-registered screen. Scope honored:
no WFO, no optimization, no rule or config changes, no reruns with alternative
settings, no data alteration, no repairs after inspecting results, TRC and SOL
never combined. **No profitability or live-readiness claim is made.**
Machine-readable manifest: `cfx_sim/output/cfx_runs/prereg_screen_manifest.json`.

## 1. Freeze record and hashes

Recorded pre-run in `output/cfx_runs/prereg_freeze_record.json`, verified
**FREEZE_OK** against the approved artifacts before execution:

| Item | Value |
|---|---|
| Strategy version | CFX-XAU-v1.0.0-screen |
| Source commit | eb54032b3637 (working tree dirty — cfx_sim not yet committed; recorded) |
| TRC config hash | 0ac57b46e4dc805e… (run-dir suffix matches) |
| SOL config hash | b13a6550e5a55b9a… (run-dir suffix matches) |
| M1 CSV sha256 | c05a6d0a9324fec9… = validation-report export ✔ |
| Tick CSV sha256 | 6614142037b6368b… = validation-report export ✔ |
| Symbol meta sha256 | adc3402d315d6d2d… ✔ |
| Data validation verdict | DATA_READY_FOR_PREREG_SCREEN ✔ |
| Screen date / env | 2026-08-16 · Python 3.14.3 · pandas 3.0.1 · numpy 2.4.3 · Windows 11 |
| Command | `python -m cfx_sim.cli prereg-screen --trc-config configs/trc_v1.json --sol-config configs/sol_v1.json --out output/cfx_runs` |

## 2. Exact tested period

Data loaded 2026-01-02 → 2026-04-26 (exclusive). Warm-up 2026-01-02 → 02-13
(31 trading days; trades there excluded by §9.2). **Counted window:
2026-02-14 → 2026-04-24** (last trading day before dev_end; ~50 trading days).
The untouched OOS interval (2026-04-28 →) was **never loaded** (data.end
2026-04-26) — not used for selection, diagnostics, or evaluation.

## 3. Data coverage used

219,527 M1 bars (bars CSV) + 43,678,176 ticks (2026-02-02 → 04-24) in tick
execution mode. Both fingerprints match `docs/DATA_VALIDATION_REPORT.md`.
Good Friday 2026-04-03 closed (documented holiday).

## 4. TRC verdict — **INSUFFICIENT_SAMPLE**

0 eligible trades (< 150). Per the frozen rule: not PASS, not FAIL; no filter
relaxation; no extrapolation; WFO not unlocked.

## 5. SOL verdict — **INSUFFICIENT_SAMPLE**

0 eligible trades (< 150). One trade executed on 2026-02-12 (warm-up region)
and excluded from metrics by the pre-registered §9.2 rule. Same consequences.

## 6. Gate-by-gate results

The minimum-trade threshold is applied **before** performance gates
(spec §9.3): with 0 eligible trades in both modes, the PF_hc / NP-DD /
reject-concentration gates were **not evaluated** (`gates: {}` in both
summaries). No gate values exist to report — reporting any would be
extrapolation.

## 7. Eligible setups and executed trades

| | TRC | SOL |
|---|---|---|
| Terminal setups (decision rows) | 74 | 408 |
| Reached ENTRY_READY | 0 | 1 (warm-up) |
| Executed trades (total) | 0 | 1 |
| Warm-up trades excluded | 0 | 1 |
| **Eligible (counted) trades** | **0** | **0** |

Setup-funnel density: TRC ≈ 0.9 terminal setups/day; SOL ≈ 5.0/day. Both
funnels die overwhelmingly **before** entry mechanics engage (see §20).

## 8–10. Long/short, session, monthly results

**No eligible trades exist in either mode**, so there are no performance
splits to report (descriptive setup counts only; TRC/SOL kept separate):

- Setups by session — TRC: NY 32, off-session 29, LDN 13 · SOL: NY 159,
  off-session 165, LDN 85. (Off-session rows are warm-up/edge terminal events;
  TRC entries themselves are killzone-gated.)
- Setups by month — TRC: Jan 38, Feb 12, Mar 14, Apr 10 · SOL: Jan 107,
  Feb 101, Mar 118, Apr 83.
- Long/short: no eligible trades either side in either mode.

## 11–16. Performance statistics

Not computable from zero eligible trades, and per the authorization these
must not be extrapolated: gross/cost-adjusted results, PF, PF_hc, expectancy
(R), win rate, average win/loss (R), max drawdown (money/%/R), consecutive
wins/losses — **all N/A (no sample)**.

Descriptive only, excluded from all statistics: the single SOL warm-up trade
(SHORT 2026-02-12 16:05, KZ-level POI, factors mask 11111, exit TP, +2.0R,
+$1,192.76 at the screen's 6% risk convention). One excluded trade carries no
evidential weight.

## 17. Spread, slippage, commission, swap

No eligible trades ⇒ no realized cost totals. Engine conventions active during
the run: real tick bid/ask at fills (median spread 21–25 pt per the data
report); 30 pt constant in the SL-buffer term; commission 0.0 (spread-only
account convention); swap not modeled (known limitation).

## 18. MAE and MFE distributions

N/A — no eligible trades. (Tooling exists in
`scripts/prereg_postrun.py` and produced values for the excluded warm-up trade
only; withheld as non-evidence.)

## 19. Exit-reason distribution

Eligible trades: none. (Warm-up trade: TP.)

## 20. Rejection-code distribution (all terminal rejections)

| Code | TRC | SOL |
|---|---|---|
| RC_NO_TAP | **51** (68.9%) | **293** (71.8%) |
| RC_POI_STALE | 8 | 23 |
| RC_NO_SWEEP | 6 | 18 |
| RC_CHOCH_TIMEOUT | 4 | 4 |
| RC_OPPOSITE_CHOCH | 3 | 27 |
| RC_DISP_FAIL | 1 | 37 |
| RC_LOCATION_FAIL | 1 | 0 |
| RC_TREND_QUALITY_FAIL | 0 | 3 |
| RC_FRIDAY | 0 | 2 |
| Total | 74 | 407 |

## 21. RC_STOP_TOO_WIDE frequency and share

**0 occurrences in both modes (0.0% of rejections).** The stop-width squeeze
predicted from the golden-fixture engineering never engaged, because setups
died earlier in the funnel — overwhelmingly at the POI-tap stage.

## 22. POI-type distribution (bound POI across all terminal setups)

| Type | TRC | SOL |
|---|---|---|
| FVG | 30 | 144 |
| KZ level | 19 | 104 |
| OB | 14 | 110 |
| iFVG | 8 | 31 |
| Swept extreme | 3 | 19 |

At ENTRY_READY: TRC none; SOL 1 (KZ level, warm-up).

## 23. Signal-quality-factor distribution

Factor masks are recorded only at CHoCH evaluation; almost no setup survived
to that stage. TRC: 2 CHoCH-stage rejections (1 × displacement fail,
1 × location fail — masks logged in decisions.csv). SOL: 40 CHoCH-stage
factor rejections (37 displacement, 3 trend-quality). The single complete mask
observed was `11111` (SOL warm-up entry).

## 24. Determinism and causality checks

- **Determinism**: the identical frozen command re-executed to
  `output/cfx_runs_det/` → decisions.csv, trades.csv, equity.csv
  **byte-identical** (sha256-matched) and summary metrics/verdict/hashes
  identical for both modes. **PASS.**
- **Causality**: bars truncated at 2026-04-01 (scratch config, frozen configs
  untouched), TRC re-run → all **64/64** pre-cut decision rows byte-identical
  to the full run. No future data changed an earlier decision. **PASS.**

## 25. Integrity / reconciliation checks

All pass, both modes: output config hashes = pre-run hashes; data fingerprints
match; strategy version unchanged; frozen parameters unchanged (config hash
equality is the proof); only the six registered axes are marked OPT and **no
optimization occurred** (single fixed-parameter run per mode); TRC/SOL outputs
in separate run dirs; every trade maps to a valid, unique signal identity with
an ENTRY_READY record; every rejection carries a stable RC code from the
frozen enum; P&L ↔ equity-curve reconciliation exact; R ↔ risk reconciliation
exact; no trade outside the permitted period. FSM history note: per spec §8
the log records terminal transitions (ENTRY_READY / COMPLETED / INVALIDATED
with reason codes); the SOL trade's full lifecycle is reconstructable from its
rows and the golden replay harness.

## 26. Limitations

1. **This screen answers "does the frozen confluence stack produce enough
   setups?" — the answer is no** (0 eligible entries in ~50 counted days
   against a 150-trade requirement). It says nothing about the profitability
   of the ideas; that question was never reached.
2. The funnel bottleneck is concentrated and factual: ~70% of all terminal
   setups die as RC_NO_TAP — the single bound, freshness-filtered,
   rank-selected POI is rarely tapped within the 90-bar window. RC_POI_STALE,
   RC_NO_SWEEP and RC_CHOCH_TIMEOUT consume most of the rest. This is
   diagnosis of *what happened*, recorded for the register — acting on it
   (re-ranking, multi-POI arming, longer tap windows) would be a **new
   strategy version** with fresh pre-registration and untouched OOS, per G-2.
3. Descriptive counts above (setups/sessions/months) are diagnostics of
   sample production, not performance evidence.
4. Warm-up region carried real ticks only from 2026-02-02 (bars-only before);
   irrelevant to counted results.
5. Working tree was dirty at run time (cfx_sim itself uncommitted); all
   inputs/outputs are hash-pinned in the manifest instead.

## 27. Permitted next action

Per the frozen next-action rule for INSUFFICIENT_SAMPLE in both modes:
**neither accept nor reject CFX-XAU-v1.0.0-screen; WFO remains locked for both
modes; the only permitted path is additional pre-registered data** (e.g. a
pre-registered extension of the screen window over new, untouched data — the
2026-04-28 → 08-14 interval exists but is currently designated hold-out;
re-designating any of it for screening is an owner decision to be recorded in
the register before any run). Filter relaxation, parameter changes, and
result-driven redesign are prohibited without a new strategy version.

---

## Verdict summary

| | TRC | SOL |
|---|---|---|
| **Verdict** | INSUFFICIENT_SAMPLE | INSUFFICIENT_SAMPLE |
| Eligible trades | 0 | 0 |
| PF_hc | N/A (no sample) | N/A (no sample) |
| Expectancy (R) | N/A | N/A |
| Max DD (R) | N/A | N/A |
| Top rejections | NO_TAP 51 · POI_STALE 8 · NO_SWEEP 6 | NO_TAP 293 · DISP_FAIL 37 · OPPOSITE_CHOCH 27 |
| WFO unlocked | **No** | **No** |
