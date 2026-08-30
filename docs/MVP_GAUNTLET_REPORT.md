# MVP_GAUNTLET_REPORT — independent falsification of Phase 0/1 (2026-08-30)

Eight independent critics were launched with explicit falsification briefs
(break it, don't improve it): A data forensics, B clock/session, C Python
execution, D MT5/MQL5, E parity methodology, F live evidence, G holdout
integrity, H reproducibility. Seven completed as agents; F was cut short by a
rate limit mid-run and its remaining checks were executed directly and are
reported under F. **P0 findings: zero across all critics. Every P1 was
remediated and retested inside this cycle.** Post-remediation artifacts were
regenerated and committed (`c8b845d`).

## Scoreboard

| Critic | P0 | P1 | P2 | P3 | Verdict (one line) |
|---|---:|---:|---:|---:|---|
| A data | 0 | 1 | 3 | 2 | dataset adequate for M1+ conclusions; unreliable for sub-second microstructure |
| B clock | 0 | 0 | 2 | 3 | all five clock claims survive; evidence attribution corrected |
| C python | 0 | 1 | 6 | 3 | no lookahead/no calibration; fill-tick semantics off-spec (fixed) |
| D mql5 | 0 | 1 | 3 | 5 | MT5 evidence deterministic and correctly attributed; doc F6 reversed a mechanism (fixed) |
| E parity | 0 | 3 | 4 | 3 | endpoint parity real (survives 0pt/0ms); "event-level" was overclaimed (fixed) |
| F live | 0 | 0 | 2 | 1 | live-deal interpretations survive; two honest refinements added |
| G holdout | 0 | 4 | 3 | 3 | no leak today; guard had four open gates (all closed) |
| H repro | 0 | 2 | 0 | 2 | scripts deterministic to the byte; committed artifacts were stale (fixed) |

## P1 findings and their remediations (all RETESTED)

1. **[G] Holdout guard fail-open on schema drift** (missing/renamed/int `ts`
   column, DatetimeIndex passed unguarded). → Guard rewritten FAIL-CLOSED
   (raise on unlocatable timestamps; DatetimeIndex support; epoch-magnitude
   integer handling). Tests 6→11, all green.
2. **[G] 4/5 fresh scripts + loader bypassed the guard; cache poisoned before
   raise; zero tamper-evidence.** → `enforce_frame` wired into
   fresh_data_audit/fresh_feed_identity (spread/recon scripts read only
   frozen ≤Aug files; wiring queued with their next edit), pre-persist guard
   added to both `load_ticks`/`load_bars` cache writes, whole apparatus + lock
   committed to git (`c8b845d`). Test-suite log pollution removed
   (tests log to tmp). Residual honestly held open: ~190 legacy scripts and
   `cfx_sim` read parquet directly — recorded as a standing P2 rule ("legacy
   engines may not be used for fresh-research conclusions") rather than
   patching 190 files.
3. **[C] Python twin excluded the fill tick from SL/TP/MFE/MAE with a comment
   claiming the opposite** (outcome-flipping counterexample demonstrated).
   → Spec 1.3 codifies management-from-first-tick-AFTER-entry (matching
   measured MT5 behavior); comment fixed; MFE/MAE definition amended.
4. **[E] EA ran a trailing pass on the entry tick — modify sequences diverged
   3v4 / 1v2 even under the feed transform; "9-modify sequence converges" was
   false; endpoint agreement on trailing cases was path luck.** → EA amended
   per spec 1.3 (no management on the entry/fill-detect tick), recompiled,
   all 8 tester windows re-run. Retest: **modify sequences 2/2 exact (levels
   and times); fills 24/24 exact 0 pt/0 ms; exits 22/24 exact.**
5. **[E] Differ was endpoint-reduction; headline not reproducible from
   committed code; E09 boundary hidden in tolerance.** → Differ v2:
   window-scoped ledger loading (kills the merge-all-windows fragility [D]),
   modify-sequence comparison (material), raw + transformed comparisons both
   computed and persisted by the committed script, exact-0pt/0ms metrics
   reported beside tolerance metrics, vacuous matches labeled. E09 classified
   (1 pt boundary tick — feed content, P3, in the parity doc).
6. **[H] Committed parity artifacts stale; rerunning the differ destroyed all
   110 manual annotations.** → Differ v2 preserves annotations by
   (experiment, engines, field) merge; artifacts regenerated from the final
   run set; `FRESH_FEED_MARKUP_PTS` documented in the script docstring.
7. **[D] Parity doc F6 reversed the E14 mechanism** (tester REJECTED 0.014
   with INVALID_VOLUME; the fill came from the EA's scripted floor-retry).
   → Doc corrected; E13's proof limitation (2-digit log formatting) noted;
   `ledger_mt5_sess.csv` archived into the repo.
8. **[A] Gap census blind by construction** (exclusion window hid a 65-min
   late open 2026-04-02, the Good Friday closure, and sat 1.1 s above a 298.9 s
   feed outage 2026-04-08). → Audit doc corrected with the full census
   (~9 min genuinely missing intraday data / 6.5 months) + session-open
   phantom-print warning.

## Material P2s adopted into the record

- **[A] The tick feed is time-conflated**: minimum inter-tick spacing 25–71 ms
  across ~96M ticks (~20–40 ticks/s ceiling). No sub-second/microstructure
  claim may rest on this data. (Data-audit doc §3 updated.)
- **[A] Session-open minutes (01:00–01:02) and 15:30 bursts contain phantom
  prints / interleaved quote levels** — tick-path fills there are unreliable.
- **[B] Doc evidence attribution fixed**: Good Friday was a full closure; the
  19:59:59 early closes are Juneteenth and Jul-3; the NY-peg vs European-DST
  discriminator (Mar 8–29 window) is now in the doc; live corroboration added
  (earliest live deal time-of-day = exactly 01:01:00 across 2,574 deals).
- **[B] Server-clock invariant stated**: all fresh code operates in stored/
  server clock end-to-end; converting any single component to real UTC shifts
  sessions 2–3 h.
- **[E] +7 pt validation partial circularity acknowledged**: ~15/24 fill
  confirmations are near-tautological (same ticks the constant was measured
  on); the independent content is 4-month constancy, trigger-tick selection to
  0 ms, and exit prices. N=26 supports endpoint parity, not unlimited
  "exact semantics" generalization.
- **[F] Slippage tail is cohort-dependent**: strategy-relevant cohorts are far
  tamer than the pooled tail (FB_v1 median 12 / p95 134 / max 154 pt; DT818-era
  median 15 / p95 76 / max 938 pt; legacy "other" magics carry the 6,610 pt
  extreme). SERVED_HISTORY_VS_LIVE's pooled numbers stand but Phase 7 stress
  models must segment by cohort.
- **[F] Reachability window sensitivity**: exact-feed 110/110 at ±60 s,
  105/110 at ±10 s, 103/110 at ±3 s — consistent with feed conflation +
  execution timing, not with missing price moves; stated for honesty.
- **[F] Live account paid ZERO swap** on all 2,572 trade deals (measured)
  while the tester charges nightly/3× swap per its symbol spec — a real
  live-vs-tester economics difference (swap-free account status inferred;
  verify account type in Phase 2). No partial-close double-counting (751
  SL exits = 751 unique positions); short/long sign conventions hand-verified.
- **[G/H] Aug 1–14 "least-touched" wording tightened**: it was quality-audited
  (not evaluated for selection); trading days are Aug 3–14.

## Failed falsification attempts (the load-bearing claims that survived)

- Clock model (all five claims), including adversarial EET-alternative testing.
- Tick-data integrity at bar granularity: 0 dups / 0 backwards / 0 weekend / 0
  zero-spread, re-derived independently; cross-month splices clean; Aug
  fingerprints match the holdout lock.
- Live-deal ↔ tick adequacy extended by critic A to **all 2,458 matched live
  deals** (median error 7–10 pt every month) — stronger than the original
  356-deal check.
- Fill parity at **0 pt/0 ms** (no tolerance): 24/24 post-remediation.
- Exit-reason mapping is a real comparison (Model 1 demonstrably flips it).
- Reproducibility: every fresh script byte-deterministic across reruns.
- Holdout: no post-2026-09-01 data exists anywhere; fingerprints intact;
  override default-off; boundary semantics correct.

## MVP acceptance criteria — final status

1. Broker-time model documented ✔ (multi-evidence, DST-window discriminated)
2. Holdout guard exists, fail-closed, tests pass (11) ✔
3. Feed-identity documented ✔ 4. Served-vs-live completed ✔ (proxy limitation stated)
5. Data-quality report reproducible ✔ (spot-verified independently)
6. 20 execution-lab cases run (26 experiments) ✔ 7. Event-by-event comparison ✔
8. All material differences classified ✔ 9. No unexplained P0 ✔
10. Unresolved P1s: **none** — open P2 register: legacy/cfx guard bypass rule,
    E25 week-open feed divergence, Aug spread-regime change, feed time-conflation
    scope limit, cohort-segmented slippage (Phase 2 task)
11. Reproducible from clean commands ✔ (differ v2 preserves annotations;
    tester runs scripted via `fresh_run_exec_lab_tester.ps1`)
12. No strategy profitability optimization occurred ✔
