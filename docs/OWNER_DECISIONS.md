# OWNER_DECISIONS — CHoCH_v1

Companion to `docs/STRATEGY_SPEC.md`. Only decisions that genuinely require owner approval. Everything else is a named input with a default in the spec (§6). Effects are qualitative expectations, not measurements — nothing here is a profitability claim.

**Owner rulings applied 2026-08-15. Frozen research definition: `CFX-XAU-v1.0.0-screen`.** OD-1…OD-3 RESOLVED; OD-4…OD-8 provisionally approved for v1 at their recommended defaults. Changing any resolved or provisionally-approved decision after viewing results creates a new strategy version and requires new untouched OOS evaluation. See the **Decision register** at the end of this file.

---

## OD-1 — TRC higher-timeframe alignment strictness

**STATUS: RESOLVED 2026-08-15 — Option A.** TRC requires H1 and M15 aligned with the trade direction; H4 and D1 may be aligned or neutral but must not oppose.

**Question**: What exactly must the D1/H4/H1/M15 bias vector show before TRC may trade a direction?

| Option | Rule | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | H1 **and** M15 aligned; H4/D1 neutral-or-aligned (never opposing) | Medium | Good — blocks true counter-HTF trades without demanding rare 4-TF agreement | Low |
| B | Any 3 of 4 aligned, none opposing | Slightly higher | Slightly weaker — allows H1-opposing trades when D1+H4+M15 agree | Low |
| C | All 4 aligned | Low (few qualifying windows on gold; D1 lag dominates) | Strongest filter but starves the sample — screen may fail on trade count alone | Low |

**Recommendation**: A. It matches the PDF's intent (trade with HTF flow) while keeping enough setups to reach the 150-trade screen gate.

---

## OD-2 — SOL counter-trend permission

**STATUS: RESOLVED 2026-08-15 — Option A.** SOL may not trade against M15; M15 must be aligned or neutral. **Option B is quarantined as a separate future v2 counter-trend cohort experiment: it must not be enabled, tested, optimized, or blended into v1.**

**Question**: May SOL take trades against the M15 bias (i.e., true reversals)?

| Option | Rule | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | No: M15 must be aligned or neutral (spec default) | Medium | Protects SOL from the counter-trend graveyard (4 prior gold reversal designs < PF_hc 1.10) | Low |
| B | Yes, but only with sweep + range-extreme both true, and results reported as a separate cohort against the 1.10 bar | Higher | Honest way to re-test the reversal thesis with the new confluence stack; risk of another marginal-pass temptation | Medium (cohort split in reporting) |
| C | Yes, unrestricted (pure research mapping) | Highest | Lowest — mixes cohorts, hardest to interpret | Low |

**Recommendation**: A for v1. If the owner wants the reversal question re-opened, B is the only defensible form — pre-registered cohort, 1.10 bar, no blending.

---

## OD-3 — Retest zone definition

**STATUS: RESOLVED 2026-08-15 — Option A.** CHoCH-level retest band at the existing default of ±0.35 ATR(M1). **Option B is quarantined as a separate future v2 retest experiment: it must not be selected after viewing disappointing v1 results unless treated as a new research hypothesis with new untouched OOS data.**

**Question**: After the M1 CHoCH, what zone must price return to before the confirmation candle counts?

| Option | Zone | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | Band around the CHoCH level: ±0.35 ATR(M1) | Medium | Most deterministic; one parameter; matches "retests the CHoCH level" in the cheatsheet | Low |
| B | The OB/FVG created by the displacement leg (breaker-style) | Lower (zone often missed) | Closer to the journal's actual entries ("retest of breaker / 1m FVG"); two more formation rules on M1 | Medium |
| C | Union of A and B | Highest | Loosest definition; risks retest becoming vacuous | Medium |

**Recommendation**: A for the screen (cleanest attribution). B is a v2 candidate if screen results suggest entries are chronically late/shallow.

---

## OD-4 — Risk per trade and trade caps

**STATUS: PROVISIONALLY APPROVED FOR v1 — Option A** (1.0%/trade; 2/session, 3/day; daily halt −3R or −3%). Changing this after viewing results creates a new strategy version and requires new untouched OOS evaluation.

**Question**: Live-intent risk settings (screens always use the house 6% convention for comparability).

| Option | Settings | Frequency impact | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | 1.0%/trade; 2/session, 3/day; daily halt −3R or −3% | n/a (caps rarely bind at expected signal rate) | Conservative for an unproven edge; MC-testable | Low |
| B | 1.5%/trade (FB_v1 stream parity); same caps | n/a | Matches house sizing but skips the "prove it first" step | Low |
| C | 0.5%/trade probation month, then A | n/a | Most cautious; slower evidence accumulation in money terms (trade evidence identical) | Low |

**Recommendation**: A, with C acceptable if first live month coincides with high-impact regime.

---

## OD-5 — Close open trade on bias flip?

**STATUS: PROVISIONALLY APPROVED FOR v1 — Option A** (no exit on bias flip; bracket manages the trade). Changing this after viewing results creates a new strategy version and requires new untouched OOS evaluation.

**Question**: If M15/H1 bias flips against an open position, does the EA exit early?

| Option | Rule | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | No — bracket manages the trade (spec default) | n/a | Deterministic, sim-friendly; average hold is short (M1 bracket), flip rarely arrives in time | Low |
| B | Yes — market-close on confirmed M15 CHoCH against position | fewer full-SL hits, more scratches | Path-dependent; harder sim/tester parity; journal evidence says early exits were the leak, not the fix | Medium |

**Recommendation**: A. Revisit only if WFO shows large adverse-excursion tails that a structural exit would truncate.

---

## OD-6 — Session hours (server = UTC+3)

**STATUS: PROVISIONALLY APPROVED FOR v1 — Option A** (London 10:00–13:00, NY 15:30–19:00, Asia 01:00–08:00 server; frozen, ±1h perturbation test only). Changing this after viewing results creates a new strategy version and requires new untouched OOS evaluation.

**Question**: Exact killzone and Asia windows.

| Option | London / NY / Asia (server) | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | 10:00–13:00 / 15:30–19:00 / 01:00–08:00 | Medium | ICT-conventional killzones; covers all 13 journal trades; ±1h sensitivity leg already in protocol | Low |
| B | Wider: 09:00–14:00 / 15:00–20:00 / 01:00–09:00 | Higher | Dilutes the killzone thesis; more Asia-adjacent chop at London edges | Low |
| C | NY-only (single window) | Lower | Cleanest single-session test; loses London where half the journal's trades occurred | Low |

**Recommendation**: A, frozen after the screen (hours are a classic overfit axis; the ±1h perturbation test is the guard).

---

## OD-7 — Entries per CHoCH event

**STATUS: PROVISIONALLY APPROVED FOR v1 — Option A** (1 entry per CHoCH event). Changing this after viewing results creates a new strategy version and requires new untouched OOS evaluation.

**Question**: If the first confirmation entry is invalidated or stopped, may the same CHoCH produce a second entry?

| Option | Rule | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | 1 entry per CHoCH (spec default) | Baseline | Cleanest attribution; no revenge-entry pathway | Low |
| B | 2 entries if the retest zone holds and expiry hasn't passed | +10–30% entries (guess, unmeasured) | Second entries fight the wick-break warning (first failure often precedes deeper retracement) | Medium |

**Recommendation**: A. B only as a WFO axis later if screen shows many `RC_INVALIDATED_LEVEL` rejects followed by clean continuations (measurable from reason codes).

---

## OD-8 — Weekly levels at launch

**STATUS: PROVISIONALLY APPROVED FOR v1 — Option A** (PWH/PWL off; PDH/PDL only). Changing this after viewing results creates a new strategy version and requires new untouched OOS evaluation.

**Question**: Enable PWH/PWL as liquidity/POI levels in v1?

| Option | Rule | Frequency | Robustness | Complexity |
|---|---|---|---|---|
| **A (recommended)** | Off in v1 (PDH/PDL only) | Baseline | Weekly levels bind rarely on an M1 system; each extra POI type adds overlap/ranking surface | Low |
| B | On | Slightly higher | More faithful to "HTF liquidity" in the PDF; more ranking collisions to audit | Low |

**Recommendation**: A. Flip the flag in a later sensitivity run; it's one boolean.

---

## Review addendum (2026-08-15 adversarial review)

**STATUS: APPROVED BY OWNER 2026-08-15** — both methodology changes retained:

1. **WFO parameter axes cut 12 → 6** (spec §6): at realistic out-of-sample trade counts, 12 axes cannot satisfy the ≥30-trades-per-axis rule; the demoted axes are screen-swept once, then frozen.
2. **WFO headline verdict restricted to post-2026-04-25 OOS windows** (spec §9.4): OOS windows inside the development sample are contaminated by exploratory iteration; headline conclusions use only untouched post-development OOS windows.

Additional owner rules recorded 2026-08-15:

3. **INSUFFICIENT_SAMPLE outcome**: fewer than 150 eligible screening trades produces `INSUFFICIENT_SAMPLE` — never PASS or FAIL (spec §9.3, §9.6).
4. **No post-hoc relaxation**: missing statistical power must not justify relaxing filters after examining results (spec §9.3, §9.7).

---

## Decision register — CFX-XAU-v1.0.0-screen

| ID | Selected option | Rationale | Affected rules | Approval status | Date | Strategy version |
|---|---|---|---|---|---|---|
| OD-1 | A — TRC: H1+M15 aligned, H4/D1 must not oppose | With-HTF-flow intent without starving the 150-trade gate | Spec §3, §4.8 TRC predicate | RESOLVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-2 | A — SOL: M15 aligned or neutral, counter-M15 forbidden | Avoids the gold counter-trend graveyard; Option B quarantined as v2 cohort experiment (not enabled/tested/optimized/blended in v1) | Spec §3, §4.8 SOL predicate, §9.7 | RESOLVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-3 | A — LEVEL_BAND retest, ±0.35 ATR(M1) | Most deterministic, one parameter, matches cheatsheet; Option B quarantined as v2 experiment (new hypothesis + new untouched OOS required) | Spec §4.9.2, §6 `Inp_RetestZoneMode` | RESOLVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-4 | A — 1.0%/trade, 2/session, 3/day, halt −3R or −3% | Conservative for an unproven edge | Spec §4.10 | PROVISIONALLY APPROVED v1 | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-5 | A — no bias-flip exit | Deterministic; bracket manages trade | Spec §4.8, `Inp_ExitOnBiasFlip` | PROVISIONALLY APPROVED v1 | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-6 | A — LDN 10:00–13:00, NY 15:30–19:00, Asia 01:00–08:00 (server) | ICT-conventional; covers journal evidence; hours frozen, ±1h perturbation only | Spec §4.1, §4.6, §6 | PROVISIONALLY APPROVED v1 | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-7 | A — 1 entry per CHoCH | Clean attribution; no revenge-entry path | Spec §4.4, §6 | PROVISIONALLY APPROVED v1 | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| OD-8 | A — PWH/PWL off | Rare binding on M1 system; less ranking surface | Spec §4.1, §4.7, §6 | PROVISIONALLY APPROVED v1 | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| ADD-1 | 6 OPT axes (from 12) | ≥30 OOS trades/axis arithmetic | Spec §6, §9.7 | APPROVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| ADD-2 | Headline OOS = untouched post-dev windows only | Dev-region OOS contaminated by iteration | Spec §9.2, §9.4 | APPROVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| G-1 | INSUFFICIENT_SAMPLE outcome (<150 screen trades) | Small samples are neither evidence for nor against | Spec §9.3, §9.6 | APPROVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |
| G-2 | No filter relaxation after examining results | Post-hoc loosening = overfitting by construction | Spec §9.3, §9.7 | APPROVED (owner) | 2026-08-15 | CFX-XAU-v1.0.0-screen |

Any change to a RESOLVED or PROVISIONALLY APPROVED row after viewing results ⇒ new strategy version (e.g. `CFX-XAU-v1.1.0-…`) + new untouched OOS evaluation; the register is append-only (new row per version, old rows never edited).

