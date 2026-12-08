# PRE_SCREEN_AUDIT — simulator hardening pass (2026-08-16)

Scope: final hardening before any real market data is screened. No strategy
screen was run; no parameters optimized; no MQL5 code written; no trading rule
changed to satisfy a test. No profitability claim.

## 1. Strategy version

**CFX-XAU-v1.0.0-screen — retained.** All five ambiguity dispositions are
non-behavioral clarifications of rules the tested simulator already implemented
(the spec text changed; the code did not). The warm-up rule is measurement
protocol — it defines which trades *count* in a screen, not how any signal,
entry, stop, or exit behaves, and no screen has ever been run under the old
(absent) definition. The stored golden fixtures re-verify **byte-identical**
after the entire pass, which is the operational proof that no signal, entry,
stop, or exit behavior changed — hence no v1.0.1.

## 2. Five-ambiguity disposition table

| # | Item | Spec rule (quoted) | Implemented behavior | Class | Affects |
|---|---|---|---|---|---|
| 1 | Protected-level side-sanity guard | §2.5: "If no such pivot exists yet, the previous protected low carries forward." | A carried protected low at/above its own break close (or high at/below) reads as absent until a pivot lands in the interval; no CHoCH can fire against an absent level. A literal carry-forward yields alternating CHoCH events every bar against levels from the abandoned state — incoherent under §2.4 ("a CHoCH is a discrete state transition"). | **A — faithful clarification** (now spec §2.5) | Signal eligibility: suppresses only structurally meaningless CHoCH events; no coherent signal is removed |
| 2 | EQ pools pair from raw pivots | §2.2: "The non-surviving pivot remains eligible as liquidity (§4.1)." §4.1: "≥ 2 confirmed M15 swing highs within EqTol…" | EQH/EQL pairing scans the raw confirmed-pivot stream including merge non-survivors. Near-equal pivots are exactly the ones §2.2 merges, so a survivors-only reading makes §4.1 pools unreachable — the two sections force this resolution. | **A — faithful clarification** (now spec §4.1) | Signal eligibility via F1 (sweep availability); implements the only reading under which §4.1 is satisfiable |
| 3 | BOS re-trigger gating | §2.6: "BOS: body close beyond the most recent same-direction structural pivot (continuation)." | A pivot consumed by the last break cannot re-fire; the referenced pivot must have confirmed after the last break or lie beyond the broken level by > margin. Without it, BOS re-fires every bar beyond the broken level and corrupts §2.5 intervals (breaks must be discrete events for "between the previous and the last structural-break" to be well-defined). | **A — faithful clarification** (now spec §2.6) | Protected-level intervals → indirectly signal eligibility; removes only degenerate repeat events |
| 4 | `RC_RETEST_TOO_DEEP` unreachable at frozen defaults | §4.4(a): "body close back below `protected_high − 0.10 ATR`"; §4.9.3: "must not body-close below `P − 0.75 ATR`" | Fixed evaluation order (floor → level-inval → depth → timeout → session → confirmation). At frozen defaults 0.10 < 0.75, so a deep close always terminates as `RC_INVALIDATED_LEVEL` first. Both rules kill the setup on the same bar — outcomes identical, only the reason label differs. Verified both ways by tests (default → `RC_INVALIDATED_LEVEL`; widened buffer → `RC_RETEST_TOO_DEEP`). | **C — unreachable/dead at frozen defaults** (ordering now spec §4.9.3) | Reason-code attribution only; zero effect on eligibility, timing, stops, or results |
| 5 | SL-sizing ATR reference | §2: "every ATR-relative comparison applied to bar t … uses the ATR value as of the close of bar t−1"; §4.10: "`Inp_SLBuffer_ATRmult (0.50) × ATR(M1,14)`" (reference bar unspecified) | Sizing uses the ATR at the confirmation bar's close. The sizing event occurs at the first event **after** that close, so this *is* the §2 convention applied to the fill event ("t−1" of the fill is the confirmation bar) — no self-reference exists because the buffer measures nothing about the confirmation candle. | **A — faithful clarification** (now spec §4.10) | Stop placement and the MaxStop bound — but only versus a hypothetical alternative reading that was never implemented; actual behavior unchanged since first build |

No item was classed **B** (material strategy change) or **D** (unresolved owner
decision); no new owner decision was required and none was added.

## 3. Rule-to-code traceability changes

- STRATEGY_SPEC.md gained explicit deterministic text at §2.5 (side-sanity),
  §2.6 (BOS consumption), §4.1 (raw-pivot EQ pairing), §4.9.3 (evaluation
  order + shadowing note), §4.10 (sizing ATR reference), §9.2 (warm-up rule)
  — each tagged "clarification, 2026-08-16 hardening pass".
- Code: `screen.py` excludes pre-`dev_start` spin-up trades from metrics/gates
  (logged with a warning); `wfo.py` reserves `warmup_days` (default 30) before
  every window and counts only in-span trades; `config.py` accepts
  `wfo.warmup_days`; frozen configs load data from 2026-01-02. Typing cleanup
  (Task 2) refactored `bars.aggregate` to a non-optional accumulator and
  replaced the trade→FSM monkey-patch with a driver-side map — both verified
  behavior-identical by the byte-level golden check.
- SIMULATOR_PARITY_CONTRACT.md now cites the spec as the origin of all five
  rules and adds the warm-up requirement for EA tester parity runs.

## 4. Test results

`python -m pytest tests -q`: **51 passed, 0 failed** (~88 s) — the original 49
plus warm-up counting and WFO warm-up-reservation tests. Includes the golden
end-to-end fixture (TRC long, +2.0R, factors `11111`), determinism, causality,
tick-order fills, and all governance tests.

## 5. Ruff results

`ruff check src tests`: **All checks passed** (0 findings). 44 initial findings
(38 auto-fixes + 6 manual: dict-literal, direct-return, two collapsed ifs,
`subprocess check=False`, slots order, import fixes) resolved with no logic
change.

## 6. Mypy results

`mypy src/cfx_sim --ignore-missing-imports`: **Success: no issues found in 23
source files** (from 70 findings). Resolved by real types, not suppression:
`object` fields replaced with concrete types (`Bar`, `SymbolMeta`,
`SweepEvent`, `StructEvent`, `DealingRange`, `POI`, `OrderIntent`);
non-optional accumulator for aggregation; explicit `None` filtering for pivot
merges; invariant `assert`s only where a runtime guard already established the
invariant (each carries an inline justification comment). Zero `type: ignore`,
zero added `Any`, no strictness weakening, no disabled categories. One
informational `annotation-unchecked` note remains (untyped-function-body
notice, not an error).

## 7. Causality and determinism results

- `test_golden_run_is_deterministic`: two fresh runs → byte-identical decision
  logs and trade lists. **PASS**
- `cfx-sim golden`: regenerated output matches the **stored** pre-hardening
  fixture hashes byte-for-byte → the whole pass was non-behavioral. **PASS**
- `test_future_data_does_not_alter_past_decisions`: truncating the final 6
  hours leaves every earlier decision byte-identical. **PASS**
- `python -m compileall src/cfx_sim`: clean. **PASS**
- Configuration governance: frozen-param guard, unknown-key rejection, WFO
  gate refusals (non-PASS screen, hash mismatch, mode blending) all re-pass.

## 8. Required historical-data periods (from the spec — none invented)

| Partition | Definition | Source |
|---|---|---|
| Warm-up | ≥ 30 trading days of M1 before the first counted bar; screen data load starts **2026-01-02** | §9.2 warm-up rule |
| Development / screen | **2026-02-14 → 2026-04-25** (counted trades) | §9.2 |
| WFO | rolling IS 20 trading days → OOS 5, step 5, ≥ 6 windows, each window warm-up-reserved; span 2026-02-14 → latest | §9.4, configs |
| Headline (untouched) OOS | WFO OOS windows starting **after 2026-04-25**; hold-out region 2026-04-28 → latest, touched once post-freeze | §9.2, §9.4 (ADD-2) |
| Min trades | **150** eligible screen trades per mode (else INSUFFICIENT_SAMPLE); **180** headline OOS trades (else INSUFFICIENT_SAMPLE) | §9.3, §9.7 |
| Tick coverage | Required for any gate-bearing verdict (`require_ticks_for_verdict`): **2026-02-14 → latest** minimum; recommended from 2026-01-02 so warm-up-region open trades manage identically | §9.1 |
| M1 coverage | **2026-01-02 → latest**, continuous weekdays, server-time or declared IANA tz | §9.2 + data contract |
| Timezone | Server UTC+3 fixed offset, or a declared IANA zone; DST-ambiguous/nonexistent timestamps rejected | A2, data contract |

**Can 2026-only data satisfy the protocol?** Yes. Jan 2 → Feb 13 provides ~30
trading days of warm-up; dev, hold-out, and WFO all lie inside 2026 (this also
honors the owner's FB/ORB-era 2026-only scope). The partitions are disjoint
where the protocol requires it (dev vs hold-out) and the WFO headline filter
handles the deliberate overlap of WFO with the dev region (ADD-2). **No
blocker; no new periods invented.**

## 9. Data acceptance criteria

A data set is accepted for the pre-registered screen when ALL hold:
1. `cfx-sim validate-data` passes: columns per contract, tz-aware after
   declared-zone localization, sorted, unique, OHLC-consistent, ask ≥ bid.
2. M1 covers 2026-01-02 → data end with no missing full trading day inside
   Mon–Fri (weekend gaps expected; holiday gaps documented in the run notes).
3. Ticks cover ≥ 2026-02-14 → data end for tick-mode runs; every M1 bar in
   the counted span has a non-empty tick slice or the run reports the gap.
4. Symbol metadata matches the broker export (digits ∈ {2,3}, point/tick
   consistency, tick value in account currency).
5. House tick-cache freshness check (max timestamp covers the intended end).

## 10. Remaining blockers

**None** for data import. Remaining pre-verdict conditions (unchanged, not
blockers for import): real M1+tick files wired into the frozen configs; a
tick-mode full-pipeline shakedown on real data; WFO grid runtime plan (grid
lists kept short or a process pool added) before the first WFO.

## 11. Final verdict

## **READY_FOR_DATA_IMPORT**

Static checks: 0 ruff findings, 0 mypy errors, compileall clean. Tests: 51/51.
Causality and determinism: byte-identical reruns, past decisions invariant
under future truncation, stored golden fixtures unchanged across the entire
pass. Research-period definitions: complete, disjoint where required,
satisfiable with 2026-only data, and now normative in the spec. All five
implementation ambiguities are resolved as clarifications in the specification
with no behavioral change and no new owner decisions.
