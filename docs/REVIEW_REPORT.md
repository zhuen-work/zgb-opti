# REVIEW_REPORT — CHoCH_v1 STRATEGY_SPEC adversarial review

**Reviewer role**: adversarial quantitative reviewer + MQL5 engineer. **Date**: 2026-08-15.
**Scope**: `docs/STRATEGY_SPEC.md` (pre-review revision) against the 15 requested defect classes. No code reviewed (none exists — by design).

---

## 1. Critical defects found

Ordered by severity as found in the pre-review revision.

| # | Class | Defect |
|---|---|---|
| D1 | State-machine dead end | FSM required strict tap→sweep ordering. In practice the sweep frequently *is* the tap (sweep into the POI) or precedes arming; those setups would wait in POI_TAPPED for a second sweep that never comes and expire. A structurally common — arguably the most common — setup sequence was untradeable. |
| D2 | Pivot timing / repainting risk | Protected high/low was defined over "confirmed swing lows in an interval" without stating what happens when a pivot's `confirm_time` arrives *after* the structural break that would have used it. An implementer could legally backfill the pivot and re-derive a different protected level — retroactive re-adjudication, i.e., repainting by another name. |
| D3 | Wrong-level anchoring | The §2.2 merge rule discarded the **newer** of two nearby pivots unconditionally. A marginally lower low would be ignored, leaving protected level, CHoCH level, and SL anchored to the *less* extreme price — structurally wrong stops and breaks. |
| D4 | POI lifecycle contradiction | FVG invalidation on **wick** fill vs iFVG formation on **body close through** were mutually exclusive as written: a wick-filled FVG was dead before it could ever flip to iFVG, making the iFVG feature unreachable in most paths. |
| D5 | Ambiguous units | Daily halt "≤ −min(3R, 3%)" compared quantities in different units (R vs %). Not implementable as written. |
| D6 | ATR self-reference | Displacement measured a candle against ATR *including that candle*, letting large candles partially normalize themselves (1/14 weight). Deterministic but subtly wrong; also made ATR-relative thresholds bar-content-dependent. |
| D7 | Broker-dependent points assumption | All `*_Points` defaults (sweep pen 20, min stop 150, spread 45…) silently assumed 2-digit gold (point = 0.01). On a 3-digit feed every threshold would be 10× too small. Directly contradicted the spec's own "no hard-coded pip assumptions" rule. |
| D8 | Log non-reconstructability | The schema logged ATR-multiple *inputs* but not the ATR values used, nor equity, session window, or the hard floor. ATR-relative rules, sizing, and invalidation (b) could not be re-verified from logs — violating the "reconstruct each decision" requirement. |
| D9 | Overfitting arithmetic failure | 12 OPT axes vs the spec's own ≥30-OOS-trades-per-axis rule required ≥360 OOS trades — implausible for a killzone-gated M1 system on ~6 stitched OOS weeks. The spec's optimization plan violated its own overfitting guard. |
| D10 | Duplicate-signal gap | `signal_id` was checked at entry, but an INVALIDATED lifecycle returned to IDLE with the CHoCH event still live — the same event could re-bind and re-fire. |
| D11 | Retest self-satisfaction | The CHoCH bar (which by construction trades near the level) could count as its own "touch of the retest zone", collapsing the retest requirement to vacuous in fast markets. |
| D12 | Ambiguous definitions (several) | Dealing range when latest high ≤ latest low (degenerate); "state-start extreme" in leg-height rule undefined; tap defined at tick level in §4.7 but detected at bar level in §5; F1 sweep-side wording inverted ("sell-side… mirror for bullish"); MinPriorSwings composition unstated (one-sided pivot sets). |
| D13 | Tester-mode unstated | Validation demanded intrabar SL/TP and tick-level floor checks but never mandated "Every tick based on real ticks" — an OHLC-mode tester run would have counted as "proof". |
| D14 | WFO contamination | Stitched-OOS verdict could include OOS windows lying inside the development sample where exploratory iteration had already occurred — flattering the headline number with seen data. |

Checked and **not** found defective: TRC/SOL engine sharing (fair by construction once the setfile-diff protocol was added); market-on-close fill model (no limit-fill optimism anywhere); no martingale/recovery pathways; session math in server time with drift detection; POI HTF projection from closed bars; sweep double-count (consumed on bind); Friday/cooldown/caps interactions.

## 2. Corrections made (all applied to `docs/STRATEGY_SPEC.md`)

| Fixes | Defect |
|---|---|
| §5 LIQUIDITY_EVENT transition rewritten: a qualifying sweep whose rejection close falls within `Inp_SweepToChochBars` of the current close qualifies **regardless of whether it completed before the tap or arming**; same-bar tap+sweep transitions immediately | D1 |
| §2.5 late-confirming-pivot rule: protected level re-evaluated each M1 close from pivots confirmed by then; late pivots apply **prospectively from `confirm_time`**; past breaks never re-adjudicated | D2 |
| §2.2 merge keeps the **more extreme** pivot (tie → earlier), applied prospectively; ATR reference fixed at the new pivot's confirm time | D3 |
| §4.7 iFVG lifecycle: wick-filled FVG enters retained `FILLED` state; body close through the far edge (then or later) flips it to iFVG; wick fill alone never creates one | D4 |
| §4.10 daily halt: two independent triggers (Σ result_r ≤ −3.0 **or** day P&L ≤ −3.0% of day-start equity), first to fire wins | D5 |
| §2 global convention: all ATR-relative comparisons on bar `t` use ATR at close of `t−1` | D6 |
| §2 global points convention: `*_Points` denominated in 0.01 gold-points; init reads `SYMBOL_DIGITS`, scales ×10 for 3-digit feeds, hard-fails otherwise; `Inp_ExpectedDigits` added | D7 |
| §8 schema: added `session_window; atr_m1; atr_m15; equity; hard_floor` with rationale | D8 |
| §6: OPT axes 12 → 6 (pivots, prior-BOS, leg, sweep-reject, sweep-window demoted to FRZ with a single pre-registered screen sweep); §9.7 thresholds updated (180 OOS trades) | D9 |
| §4.4 single-binding rule: a CHoCH event binds at most one FSM lifecycle ever; registry checked at CHOCH_CONFIRMED | D10 |
| §4.9: retest touch must occur strictly after bar `C`; retest and confirmation bar may coincide; confirmation earliest at `C+1` | D11 |
| §4.5 degenerate-range rule (top ≤ bottom ⇒ invalid); §2.8 leg-height formula made explicit; §4.7 tap unified to bar-close OHLC-overlap detection (live/tester/sim parity), same rule for KZ "revisit"; §4.4 F1 side convention corrected (bullish CHoCH ⇐ sell-side sweep); §2.4 MinPriorSwings requires ≥1 high and ≥1 low | D12 |
| §9.5 mandates "Every tick based on real ticks" tester mode for the proof run | D13 |
| §9.4 contamination rule: headline stitched-OOS verdict restricted to windows after 2026-04-25; dev-region OOS reported separately | D14 |
| §3 fair-comparison protocol: setfile diff must be empty outside mode-differing rows | (hardening) |
| §6 magic allocation: TRC=45001, SOL=45002 | (hardening) |

## 3. Remaining decisions

**Update 2026-08-15 (owner rulings)**: none remain open. OD-1(A), OD-2(A), OD-3(A) RESOLVED; OD-4…OD-8 provisionally approved for v1 at recommended defaults; both review-methodology changes approved; INSUFFICIENT_SAMPLE and no-post-hoc-relaxation adopted as governance rules. OD-2(B) and OD-3(B) are quarantined v2 experiments (documentation only). Full versioned register: `docs/OWNER_DECISIONS.md` under **CFX-XAU-v1.0.0-screen**.

*(Original review finding, retained for the record: eight owner-level decisions OD-1…OD-8 were open; the review added no new owner decisions, only a veto-able methodology addendum.)*

## 4. Look-ahead / repainting audit

Systematically checked, post-correction status:

- **Pivots**: `confirm_time` stamping (§2.1) + late-confirmation prospectivity (§2.5) + prospective merge (§2.2). No rule consumes a pivot before `t+R` closes. **PASS.**
- **HTF data**: POIs and bias update only on the owning TF's bar close; forming bars never read (§4.7, §4.8). Dealing range built from confirmed M15 pivots only. **PASS.**
- **Same-bar information**: CHoCH detection, factor evaluation, and confirmation all use values known at that M1 close; ATR reference is `t−1` (§2). Entry at next tick. **PASS.**
- **Levels frozen before use**: Asia H/L frozen at window end; PDH/PDL from closed D1; killzone H/L from completed windows. **PASS.**
- **Retro-fill**: log fields populated when known; FSM transitions only at bar close or entry tick; INVALIDATED paths cannot resurrect (single binding). **PASS.**
- **Residual risk (explicitly accepted, not resolved)**: equal-highs pools and OBs appear only after pivot/impulse confirmation — sweeps occurring during the confirmation delay are invisible. This is information *loss*, not look-ahead; it biases toward fewer signals, never toward optimistic ones. Documented here as an assumption.

## 5. Parameter-count and overfitting audit

- Named inputs: ~72. Of these: **6 OPT** (WFO-optimized), ~20 FRZ (single pre-registered screen sweep, then locked), remainder FIX. 
- Trade-count arithmetic: killzone-gated, one-position, capped at 3/day ⇒ realistic OOS density is low; 6 axes × 30 trades = 180 OOS trades minimum before results are interpretable — stated as a binding gate (§9.7). If the headline OOS region can't produce 180 trades, the spec now requires further pruning rather than interpretation.
- Structural overfitting risks that remain and are documented rather than solved: (a) the screen window is one 50-day regime slice; (b) SOL's permissiveness makes it a filter-value probe, not a deployable candidate, until full WFO; (c) session hours, Asia window, and killzone edges are frozen with a ±1h perturbation test — hour-tuning is forbidden; (d) house prior: four counter-trend gold designs failed PF_hc 1.10 — marginal SOL counter-trend passes must be read as noise (§9.7).
- Verdict on this axis: the optimization plan is now arithmetically consistent with its own guards. The dominant residual risk is **sample scarcity**, not parameter abundance — and the spec's response (insufficient-frequency verdict, §9.3) is the correct one.

## 6. Final implementation-readiness verdict

## **READY WITH EXPLICIT ASSUMPTIONS**

The document is deterministic, non-repainting by construction, log-reconstructable, and internally consistent after the 14 corrections above. It is **not** unconditionally READY, for these explicit, load-bearing assumptions and gates:

1. **Eight owner decisions (OD-1…OD-8) are unresolved.** Defaults exist for all, so implementation of the *engine* could begin, but TRC/SOL behaviour is not final until OD-1/OD-2/OD-3 are ruled on — and OD-2 in particular changes what the system fundamentally is.
2. **2-digit gold assumption** is now guarded, not eliminated: a 3-digit feed is handled by a documented ×10 scale; any other digit count refuses to run.
3. **Tick-data quality assumption**: the validation chain (intrabar floor checks, real-tick tester proof, sim parity ≥90%) presumes the house tick cache and broker real-tick history are both available and fresh for the full 2026 window.
4. **Signal-frequency assumption**: all statistical gates presume the system produces ≥150 screen trades / ≥180 headline-OOS trades. If it does not, the protocol's own verdict is "insufficient frequency" — a kill, not a pass. No evidence either way exists yet.
5. **No profitability claim is made or implied**; the spec defines how the question will be answered, not the answer.

Recommended next step: owner rules on OD-1…OD-8 (defaults are acceptable stand-ins for OD-4…OD-8; OD-1/2/3 materially change behaviour), then build the Python screen sim to spec §9 — still no EA code until a mode survives the screen.

---

## Post-ruling addendum (2026-08-15)

Owner rulings applied: OD-1(A), OD-2(A), OD-3(A) resolved; OD-4…OD-8 provisionally approved; methodology addendum (6 axes, untouched post-dev OOS headline) approved; INSUFFICIENT_SAMPLE third outcome and no-post-hoc-relaxation rule adopted. Research definition frozen as **CFX-XAU-v1.0.0-screen**.

Assumption 1 of the verdict (unresolved owner decisions) is thereby **discharged**. Assumptions 2–5 (digit guard, tick-data quality, signal-frequency unknown, no profitability claim) remain and are operational rather than specification gaps.

**Readiness for simulator implementation: READY.** The specification is complete, deterministic, and governance-locked for building the Stage-1 Python screen simulator. EA implementation remains gated on a mode surviving the screen and WFO per spec §9.

