# SIMULATOR_IMPLEMENTATION_REPORT — cfx_sim (CFX-XAU-v1.0.0-screen)

**Date**: 2026-08-15. **Author**: Claude (senior MQL5 quant dev role).
**Normative source**: `docs/STRATEGY_SPEC.md`. Companions: `docs/OWNER_DECISIONS.md`,
`docs/REVIEW_REPORT.md`, `docs/SIMULATOR_PARITY_CONTRACT.md`.
**No profitability claim is made anywhere in this deliverable.** No MQL5 code was written.

Pre-implementation readiness check: PASSED on all seven required items (spec
verdict READY; OD-1/2/3 resolved; OD-4..8 provisionally approved; six axes
frozen by name+range; frozen v1 defaults for everything else; PASS/FAIL/
INSUFFICIENT_SAMPLE defined; time semantics defined — exact input columns come
from the task's data contract and are pinned in the parity contract). No
`SIMULATOR_BLOCKERS.md` was needed.

---

## 1. Implemented modules (`cfx_sim/src/cfx_sim/`)

| Module | Component |
|---|---|
| `config.py` | configuration + schema validation, frozen-param registry, six OPT axes, unknown-key rejection, canonical hash |
| `contract.py` | data contract (bars/ticks), symbol metadata, digit/point normalization, tz handling incl. DST rejection |
| `sessions.py` | trading-session calendar (killzones, Asia, Friday cutoff) |
| `bars.py` | Bar/BarSeries, multi-TF aggregation with knowledge times, Wilder ATR with t−1 reference |
| `pivots.py` | confirmed-pivot engine (confirm_time, extreme-preserving merge) |
| `structure.py` | market-structure engine (trend states, protected levels, BOS/CHoCH, ranging override) |
| `bias.py` | top-down bias engine + resolved TRC/SOL predicates |
| `poi.py` | POI engine (OB/FVG/iFVG/KZ/swept/PDHL, taps, freshness, ranking) + dealing range |
| `liquidity.py` | pools (EQH/EQL/Asia/KZ/PDH/PDL) + sweep lifecycle |
| `choch.py` | displacement metrics, quality factors F1–F5, mode gating |
| `fsm.py` | setup state machine, retest engine, 31 reason codes, signal registry |
| `risk.py` | position sizing (round-down, overshoot skip), stop construction + bounds |
| `execution.py` | execution sim (bar-conservative + tick modes), trade accounting |
| `decisions.py` | §8 decision-log schema and writer |
| `engine.py` | driver (event ordering, HTF feeding, caps/halt/cooldown, logging) |
| `metrics.py` | metrics + haircut + verdict classification |
| `screen.py` | screen runner, tick bucketing, cohort reporting |
| `wfo.py` | walk-forward with gate checks, IS-only selection, headline contamination rule |
| `runio.py` | reproducible run directories (config hash, data fingerprint, env, git commit) |
| `golden.py`, `fixtures.py` | golden parity fixtures + deterministic synthetic data builders |
| `cli.py` | CLI: validate-data / screen / prereg-screen / wfo / golden / tests |

Frozen configs: `cfx_sim/configs/trc_v1.json`, `sol_v1.json`, `wfo_v1.json`.

## 2. Rule-to-code traceability

| Spec rule | Code |
|---|---|
| §2 ATR t−1 convention | `bars.ATR.ref` (exception for SL sizing documented, parity §3) |
| §2 gold-points/digits | `contract.SymbolMeta` (+ init hard-fail on digits ∉ {2,3}) |
| §2.1 pivots + confirm delay | `pivots.PivotEngine.on_bar_close` |
| §2.2 merge keeps extreme | `pivots.PivotEngine._merge` |
| §2.4–2.7 states/BOS/CHoCH/ranging | `structure.StructureEngine` |
| §2.5 protected levels, late-confirm prospective | `structure._recompute_protected` |
| §2.8 leg quality | `structure._choch` payload + `choch.trend_quality` |
| §3 mode filter sets | `choch.mode_accepts` |
| §4.1/4.3 pools + sweeps | `liquidity.LiquidityEngine` |
| §4.4 factors, single binding, invalidations | `fsm.SetupFSM._try_choch`, `_try_retest`, `SignalRegistry` |
| §4.5 dealing range | `poi.DealingRange` |
| §4.6 sessions | `sessions.SessionCalendar` |
| §4.7 POI table | `poi.PoiEngine` |
| §4.8 predicates (OD-1/OD-2) | `bias.BiasEngine.allows` |
| §4.9 retest/entry | `fsm._try_retest` + `engine._handle_pending` + `execution.try_fill` |
| §4.10 risk/caps/halt/cooldown | `risk.build_order`, `engine` caps state |
| §5 state machine | `fsm.py` (transition-per-close, cascades documented in parity §7) |
| §7 reason codes | `fsm.RC` (31 codes; `RC_POSITION_EXISTS` added per A10, documented) |
| §8 log schema | `decisions.FIELDS` |
| §9.2–9.7 screen/WFO protocol | `metrics.screen_verdict`, `wfo.check_wfo_allowed`, `wfo.run_wfo` |
| G-1/G-2/ADD-1/ADD-2 | `metrics.screen_verdict`, `config.assert_only_opt_axes_vary`, `wfo` headline filter |

## 3. Test results

`python -m pytest tests -q` → **49 passed, 0 failed** (~57 s). All 30 required
categories are covered (files: `test_pivots_structure.py` 1–7,
`test_fsm_liquidity.py` 8–12/21–22, `test_poi_bias_sessions.py` 13–20,
`test_risk_exec_screen.py` 23–30 + governance, `test_tick_execution.py`
tick-order fills, `test_integration_golden.py` end-to-end).

Golden fixture (event-by-event inspected during development): 42 synthetic
weekdays; the engineered final day produces exactly one TRC LONG — POI armed →
tapped 15:33 → EQL sweep 16:18 (extreme B+6.15) → displacement CHoCH 16:20
(level B+10.55, prior_bos 8, leg 4.4) → retest → confirmation 16:22 → market
fill 16:23 → TP exit 18:01 at exactly **+2.0R**, factors mask `11111`, zero
ambiguous bars. Exported to `cfx_sim/tests/golden/` for later MQL5 replay.

## 4. Static/type-check results

- `python -m compileall`: clean.
- `ruff check src`: **5 remaining findings**, all style-level (2 collapsible-if,
  1 dict() call, 1 subprocess-run-without-check in the best-effort git-commit
  probe, 1 needless-bool); 38 auto-fixes applied earlier; tests re-passed after.
- `ruff check tests`: 4 style findings (unused unpack names in negative tests).
- `mypy` (non-strict, ignore-missing-imports): **70 findings, none functional**
  — 35 attr-defined (duck-typed `object` parameters: symbol meta / snapshot
  stubs), 19 arg-type + 9 operator (Optional narrowing that is guarded at
  runtime: ATR warmup gates, aggregation loop guards, Optional pivot filtering).
  Full strict typing was not pursued; behavior is pinned by the 49 tests and
  the determinism/causality checks instead.

## 5. Known limitations

1. **Documented resolutions beyond spec text** (not silent — flagged here and
   in the parity contract; candidates for a spec-footnote revision):
   - *Protected-level side-sanity guard* (parity §4): a carried protected level
     on the wrong side of its own break reads as absent. Without it, stale
     levels ping-pong CHoCH events every bar. Spec §2.5's carry-forward rule
     did not address this case.
   - *EQ pools pair from raw pivots* (parity §2): near-equal pivots are exactly
     the ones the §2.2 merge collapses; §2.2's "non-survivor remains eligible
     as liquidity" was implemented literally, else EQH/EQL could never form.
   - *BOS re-trigger gating* (parity §4): a pivot consumed by the last break
     cannot re-fire a BOS; the spec's BOS wording did not exclude it.
   - *`RC_RETEST_TOO_DEEP` is shadowed at frozen defaults* (parity §7): the
     §4.4(a) 0.10×ATR invalidation always binds before the 0.75×ATR depth rule.
     Behavior is spec-faithful; the code is reachable only with a wider buffer.
   - *SL-sizing ATR reference* (parity §3): SL buffer/MaxStop use the ATR at
     the signal-bar close (sizing happens after it), a §2-exception the spec's
     §4.10 did not pin.
2. **Strategy-behavior observation from fixture engineering**: the frozen pair
   MinLeg = 3×ATR and MaxStop = 4×ATR leaves ≈1×ATR of headroom for
   spread + SL buffer + confirmation offset. Deep sweeps therefore frequently
   produce `RC_STOP_TOO_WIDE` rejections. Expect this reason code to be
   prominent in real-data screens; it is a finding, not a bug.
3. WFO gating logic is unit-tested; a full WFO run (grid × windows × sims) has
   not been exercised end-to-end (no real data present, and grid runs are
   compute-heavy). The runner selects on IS only and applies the headline
   contamination rule by construction.
4. Tick mode: execution-layer tick ordering is tested; a full-pipeline tick-mode
   run awaits real tick data (synthetic golden runs bar-conservative with zero
   ambiguity by design).
5. Commission default 0; swap not modeled (config field exists for commission).
   BE/partials are frozen OFF in v1 and implemented as no-ops.
6. Performance: ~15 s per 60k-bar sim in pure Python — adequate for the screen;
   the WFO grid (3^6 × windows) will want the axis lists kept short or a
   process pool (not built yet).

## 6. Unsupported data conditions (run refused or marked INVALID_RUN)

- Naive timestamps without a declared source timezone; DST-ambiguous or
  nonexistent local times (rejected — never guessed).
- Unsorted/duplicate bar timestamps; OHLC-inconsistent bars; ask < bid ticks.
- Symbol digits ∉ {2, 3} or point/digits mismatch.
- `execution.mode: "tick"` without a ticks file (spec §9.1 — the intrabar order
  of events is never fabricated from OHLC).
- Bar-conservative runs with `require_ticks_for_verdict: true` that hit any
  same-bar SL+TP ambiguity ⇒ verdict INVALID_RUN (metrics still reported for
  debugging).

## 7. Causality audit

Enforced invariants: closed candles only (driver feeds engines strictly in
close order); pivots visible only from `confirm_time`, never backfilled
(tests 1–2); merges prospective (test 3); HTF bars visible only from bucket-end
(test 15); HTF POIs projected only after formation; the CHoCH candle cannot
retest itself (test 11); entries at the next available event after the
confirmation close; ATR/bias/POI/pool/normalization use no future values (ATR
t−1 test 7). Empirical enforcement: `test_future_data_does_not_alter_past_decisions`
truncates the tail of the golden set and requires byte-equal decisions before
the cut. Event time vs knowledge time are recorded where they differ (pivot
`time` vs `confirm_time`; POI `formed_time`; pool `created`).

## 8. Reproducibility controls

Every run directory contains: normalized config + SHA-256 config hash, strategy
version, source git commit (best effort), SHA-256 data fingerprint, environment
versions, decision log, trade ledger, equity curve, metrics (combined + long +
short cohorts), verdict, warnings, invalid-run reasons.
`test_golden_run_is_deterministic` proves identical config+data ⇒ identical
logs; `cfx-sim golden` re-verifies the stored fixture hashes. Scripts contain
no wall-clock or randomness.

## 9. Commands for the first real-data screen

See `cfx_sim/README.md`. In short: export M1 bars + ticks to CSV → point
`configs/trc_v1.json` / `sol_v1.json` at them → `python -m cfx_sim.cli
validate-data --config …` → `python -m cfx_sim.cli prereg-screen --trc-config
configs/trc_v1.json --sol-config configs/sol_v1.json --out output/cfx_runs`.
WFO afterwards only via `cfx-sim wfo --screen-summary <summary.json>` — it
refuses without a PASS, matching hash/version, and untouched frozen params.

## 10. Verdict

## **READY_FOR_DATA_SCREEN**

---

## Addendum — 2026-08-16 pre-screen hardening pass

See `docs/PRE_SCREEN_AUDIT.md` for the full audit. Summary of changes since the
original report:

- The five §5 "documented resolutions" were audited rule-by-rule and adopted
  into STRATEGY_SPEC.md as explicit deterministic clarifications (§2.5 side-
  sanity, §2.6 BOS consumption, §4.1 raw-pivot EQ pairing, §4.9.3 evaluation
  order, §4.10 sizing ATR reference). No code behavior changed; strategy
  version retained at **CFX-XAU-v1.0.0-screen**; golden fixtures verify
  byte-identical.
- §9.2 gained the warm-up measurement rule; `screen.py`/`wfo.py` now exclude
  pre-span spin-up trades from metrics and reserve warm-up days per WFO window
  (measurement protocol, not trading behavior). Frozen configs load data from
  2026-01-02.
- Static/type debt cleared: ruff **0 findings** (src + tests), mypy **0 errors**
  in all 23 production modules (proper types replacing `object`; invariant
  asserts only where runtime guards already existed; no suppressions, no Any).
- Suite grew to **51 tests** (tick-order fills, warm-up counting) — all green;
  determinism and future-truncation causality re-verified; stored golden
  fixtures unchanged.
- Known-limitation 3 (WFO end-to-end unexercised) and 4 (tick full-pipeline
  awaiting real data) remain; limitation 1 is discharged (resolutions now
  normative).

The simulator implements the frozen specification with documented (never
silent) resolutions, passes 49 automated tests including determinism, causality
and an end-to-end golden trade, classifies outcomes exactly as PASS / FAIL /
INSUFFICIENT_SAMPLE / INVALID_RUN, and structurally prevents the prohibited
research moves (frozen-param variation, WFO without a screen PASS, TRC/SOL
blending, post-hoc filter relaxation). Remaining conditions before a live
verdict: real 2026 M1 + tick data wired into the configs, and a tick-path
full-pipeline shakedown on that data. No MQL5 work has begun; it remains gated
on a mode surviving the screen and WFO (spec §9).
