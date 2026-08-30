# FRESH_RESEARCH_SPEC — XAUUSD methodology clean-room (v0.1, 2026-08-30)

## 0. Objective

Determine, empirically, which research → backtest → validation → deployment
methodology produces historical results that translate most closely and most
predictably to a real MT5 live account on XAUUSD. Profitability is secondary;
**translation quality, reproducibility, execution parity, and generalization
are primary.** Failure ("no reliable methodology / no stable edge with this
evidence") is an acceptable, valuable result.

Companion census: `docs/FRESH_RESEARCH_INVENTORY.md`. Prior beliefs are
enumerated there (L1–L14) as hypotheses; none is an input assumption here.

## 1. Ground rules

1. **Source-of-truth hierarchy** (measured, not assumed):
   live MT5 account → MT5 tester on real ticks → raw broker tick data → Python.
   Python is never execution truth by default; MT5 tester is never assumed to
   equal live.
2. **Raw evidence reusable; conclusions are not.** Any prior number cited in a
   fresh doc must be re-derived or explicitly tagged LEGACY-UNVERIFIED.
3. **No silent repair.** Data transformations preserve originals, produce
   derived copies, and log record-counts + reasons.
4. **Fact / measurement / inference / hypothesis / unknown** labels in every
   report. UNKNOWN execution discrepancies are P1 until classified.
5. **Never tune Python until P&L matches.** Fix semantic differences only.
6. Isolation: all new artifacts under `output/fresh_research/` and `docs/`;
   production research code, EAs and setfiles are not modified during Phases 0–1
   (a new probe EA is new code, not a modification).
7. Development loop for every phase: SPEC → MVP → GAUNTLET (independent critics,
   P0–P3 findings) → RELEASE. No phase closes with open P0/P1.

## 2. What the evidence permits (constraints found in Phase 0 survey)

- **Tick-level truth exists only for 2026-02-02 → 2026-08-14** (~95.8M ticks,
  ms-stamped bid/ask, one broker, sim-account symbol `XAUUSD`). Everything
  older is bars only (M15 2022→, H4 2018→, D1/W1 2009→).
- Live deal evidence spans ~2026-04-28 → present, across two accounts and many
  EA versions; the only on-disk export covers 2026-05-11 → 05-25 (144 deals).
- The live symbol (`XAUUSD.sc`) differs from the researched symbol (`XAUUSD`);
  one overlapping tick half-month (2026-05-01→15) exists to test feed identity.
- Consequences:
  (a) long-horizon WFO-method tournaments (Phase 4) must run on **bar-level**
  engines to reach usable sample counts, with tick-level confined to 2026;
  (b) broker generalization (Phase 9) is impossible with current evidence —
  standing unresolved risk;
  (c) any "untouched holdout" claim over 2026 history is largely false (see §6).

## 3. Phase 0 — implementation plan (evidence forensics)

**0.1 Preservation (first, before anything else can invalidate it)**
- Export full deal/order history for live 21478621 (and attempt 23836999) to
  `output/fresh_research/live_evidence/deals_<login>.csv` + sha256. Read-only
  MT5 API pulls. Also snapshot current symbol specs for `XAUUSD` and `XAUUSD.sc`
  (all fields — contract size, filling modes, freeze/stop levels, sessions,
  swap long/short, 3-day-swap day, margin mode) from both accounts.
- Extend `validation_stats.json`-style sha256 fingerprints to every tick/bar
  parquet and the live exports → `output/fresh_research/data_audit.json`.

**0.2 Data audit (Phase 0A) → `docs/XAUUSD_DATA_AUDIT.md` + audit.json/csv**
Per tick month and per bar series: exact range, counts, ticks/day, monthly+
yearly coverage tables, duplicates, backward stamps, zero/negative spreads,
spread distribution (incl. per-hour and around known news times), gaps >N min
with session-aware classification (weekend/rollover/maintenance/suspicious),
quote-freeze runs (repeated identical quotes), price-jump outliers, decimal
precision, Sunday/Friday boundaries, rollover minute behavior.
Deliberate tests for the two caveats found in the survey:
- **T1 timestamp basis**: cross-check stored clock against real-UTC references
  (US data releases visible as volatility bursts; COMEX open; the March DST
  flip; `time_probe.mq5` output on the live terminal). Output: a documented
  broker-clock model (offset function of date), not an assumption.
- **T2 feed identity**: XAUUSD vs XAUUSD.sc over 2026-05-01→15 — tick-count,
  quote-alignment, spread-distribution comparison.
- **T3 history-vs-live spread**: compare MT5-served historical spreads on
  documented live spike days (e.g. 2026-05-29 08:57) with the live account's
  deal prices from 0.1 — did the served history contain the spike?

**0.3 Contract forensics (Phase 0B) → section in the audit doc**
Both accounts' symbol specs diffed; commission/swap taken from actual deal rows
(entry `DEAL_COMMISSION`, `DEAL_SWAP` fields), not from memory. Search deal
history for spec-change signatures (lot-step or stops-level violations over time).

**Phase 0 acceptance criteria**
- [ ] Every inventory item fingerprinted; audit.json regenerable byte-identically.
- [ ] Broker-clock model documented with ≥2 independent confirmations incl. DST.
- [ ] Feed-identity verdict (same/different/undecidable) with evidence.
- [ ] Live deal exports on disk, hashed, with per-field completeness report.
- [ ] Zero silent repairs; repair log (possibly empty) exists.

## 4. Phase 1 — execution laboratory

**Goal**: a deterministic Python↔MT5 event-level comparison rig, strategy-free.

**Design**
- New probe EA `ea/lab/ExecLab_v1.mq5` + Python twin `fresh/exec_lab.py`, both
  driven by the same scenario file `scenarios.csv` (experiment_id, action,
  timestamp, order type, offsets, lots) — no market logic, only scripted orders
  at predetermined broker-clock timestamps chosen from audited dates.
- MT5 side runs in Strategy Tester **Model=4 (every tick, real ticks)** and
  additionally Model=1 to measure what Model=1 distorts (tests L10). Ledger
  written from the EA itself (OnTradeTransaction) to CSV — not scraped from logs.
- Python side replays the identical cached ticks through a minimal execution
  kernel (deliberately NOT `orb_fast` — independent implementation, so the lab
  tests semantics, not one legacy engine; `orb_fast` joins as a third column in
  the tournament later).
- 20 cases per prompt (market/stop/limit both sides, SL, TP, same-bar SL+TP,
  gap-through-stop, spike, trailing, break-even, multi-order, rounding, session
  boundary, rollover, Fri/Mon, fast intrabar, modify-near-price), each on ≥3
  deterministic dates incl. one DST-flip week and one documented spike day.
- Ledger fields per the project brief (bid/ask at signal, requested vs actual
  prices, fill reason, MFE/MAE, commission, swap, net).
- Differ: `docs/PYTHON_MT5_EXECUTION_PARITY.md` + `discrepancy_ledger.csv`,
  every event-level mismatch classified {DATA, SIGNAL, TIMESTAMP, BID_ASK,
  SPREAD, TRIGGER, FILL, ROUNDING, SL_TP, COMMISSION, SWAP, SESSION,
  ORDER_STATE, EA_LOGIC, UNKNOWN}.

**Known MT5 traps the lab must design around** (from evidence, re-verified in
the lab rather than trusted): tester bools cannot flip default-true→false via
ExpertParameters (use int inputs / default-false); `TimeGMT()==TimeCurrent()`
in tester; agent log is UTF-16; single-instance terminal launch; tester needs
the account's actual symbol name.

**Phase 1 acceptance criteria (= MVP gate)**
- [ ] All 20 cases ledgered on both sides, byte-reproducible reruns.
- [ ] Every material discrepancy classified; **zero UNKNOWN** rows remaining.
- [ ] A written semantic model of MT5 execution (trigger sides, rounding,
      same-tick SL/TP resolution, stop-level enforcement) each rule traceable
      to a ledger row.
- [ ] Model=1 vs Model=4 distortion quantified per case class.
- [ ] No Python parameter was fitted to match P&L.

## 5. MVP definition (stop line)

MVP = inventory (done) + data audit + source-of-truth classification (done) +
execution lab + discrepancy ledger + validation-tournament architecture doc
(design only). **No strategy optimization inside MVP.** Then GAUNTLET: critic
agents attack data integrity, both execution engines, parity method, holdout
integrity; P0–P2 fixed and retested before RELEASE of the methodology baseline.

## 6. Holdout policy (proposed, NOT yet locked)

Finding: 2026 history is pervasively selection-contaminated (weekly WFO reopts
touched Feb–May; the gap audit touched Jun–Jul; CFX touched Jan–Apr). Honest
options, to be decided at Phase 4 kickoff and then written to
`output/fresh_research/HOLDOUT_LOCK.json`:
1. **Forward lock (primary)**: all data after the lock timestamp (≈2026-09-01 →)
   is the untouched holdout; nothing after it may be used for any selection.
   This is the only holdout with zero contamination.
2. **Aug 1–14 (secondary, "least-touched")**: pulled and fingerprinted 08-16 but
   not evaluated by any recorded experiment; usable as a weak pre-lock check,
   documented as *least-touched*, never as *untouched*.
3. Pre-2026 bars are not holdout material (usable freely for method tournaments
   since no live claims attach to them).
Access restriction: loader-level guard in fresh code that refuses reads past
the lock date without an explicit `--release-validation` flag.

## 7. Phase 2+ preview (design only at this stage)

- **Phase 2 MT5↔live**: reconstruct each live deal (both accounts) against
  served tick history; slippage/latency/frequency distributions segmented by
  session, spread pctile, volatility, order type, EA era. If deal-level joins
  are too thin (<~300 deals/segment), report insufficiency rather than model.
- **Phase 3 engine tournament**: Python kernel vs orb_fast vs MT5 Model=4 vs
  Model=1 on synthetic + simple archetype strategies; agreement metrics per the
  brief; recommendation only from measured agreement + live translation.
- **Phase 4 meta-WFO**: simulate the historical research process date-by-date
  (anchored / rolling / expanding / purged CV / fixed-holdout × multiple
  horizons) on bar-level engines over 2009→2026 D1/H4 and 2023→2026 M15;
  score by next-window forecast error (translation), not by OOS profit.
- **Phase 5 registry**: `experiment_registry.csv` append-only from the first
  fresh experiment onward (id, hypothesis, data+code hashes, metric, decision).

## 8. Threats to a scientifically valid comparison (open)

| # | Threat | Severity | Mitigation path |
|---|---|---|---|
| R1 | Served tick history ≠ live-experienced feed (spread ceiling 31 pt) | P1 | Phase 0A T3; if confirmed, tick-based stress models must be widened by live-derived spread tails |
| R2 | Live evidence thin + heterogeneous (EA churn, 2 accounts, ~3.5 months) | P1 | segment honestly; widen with forward demo/live probes; accept "insufficient" verdicts |
| R3 | Broker-clock/DST mislabeling contaminates every timestamp join | P1 | Phase 0A T1 before any cross-system join |
| R4 | Single broker, single instrument | P2 | record as unresolved; optional second-broker demo feed later |
| R5 | Old-account (23836999) history may be unretrievable | P2 | attempt export first; else scope Phase 2 to current account |
| R6 | Tick depth (6.5 mo) too short for intraday WFO-method conclusions | P2 | method tournament on bars; tick era reserved for execution studies |
| R7 | Researcher contamination — this workspace's author knows prior results | P2 | prereg each experiment (hypothesis before run), critics attack selection |
| R8 | Tester artifacts not preserved historically | P3 | lab writes its own ledgers; keep all reports |

## 9. Immediate next actions (await owner approval)

1. Approve holdout policy direction (§6) — forward lock date proposal 2026-09-01.
2. Approve Phase 0.1 preservation exports (read-only MT5 pulls, both accounts).
3. Then: implement data audit (0.2/0.3) → execution lab (Phase 1) → GAUNTLET.
