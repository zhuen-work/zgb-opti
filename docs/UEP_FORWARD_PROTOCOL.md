# UEP_FORWARD_PROTOCOL — pre-registered 2026-08-31, BEFORE any forward data

Candidate: **UEP_v1**, frozen (hashes + params in
`output/fresh_research/forward/UEP_FREEZE.json`; commit recorded). Forward
holdout opens 2026-09-01; primary checkpoint **2026-12-01**. Any strategy
change = UEP_v2 with a new forward period. Rejected EAs (DLR/PDC) stay dead.

## 1. Primary question
Not "did it make money" — **did UEP behave inside the range implied by the
frozen methodology**, on the five quotable quantities only: edge sign, trade
count, win rate, DD band, execution translation. No PF/expectancy point
targets exist.

## 2. Pre-registered expectation ranges (from 39 pre-holdout 3m windows)

| Quantity | Expected 3m band (p10–p90) | Median |
|---|---|---|
| Trade count | **21 – 33** | 27 |
| Win rate | **0.41 – 0.69** | 0.55 |
| Max drawdown | **2,900 – 9,600 pt** | 5,000 pt |
| Edge sign | positive in **74%** of historical windows (72% excl-2026) | + |
| Entry slippage (live/shadow) | p50 ≤ ~17 pt / p95 ≤ ~117 pt (historical cohort) | — |

Realizations inside band → consistent; outside band → investigated, classified
(strategy / execution / methodology / data failure — §6), never patched.

## 3. Three tracks
- **A — Python expectation**: frozen `fresh_ea_engine.py` (hash recorded) run on
  forward M15 bars; no future info. Sanctioned holdout access: forward scripts
  only, `FRESH_HOLDOUT_RELEASE=1`, every access auto-logged to
  `holdout_access_log.jsonl` (audit trail is part of the record).
- **B — MT5 Model-4 replay**: frozen EX5 (`a6afe9d0…`) replayed once ticks for
  the forward window are served; trade-level compare, aggregate parity not
  accepted.
- **C — Shadow live**: `UEP_v1_shadow.ex5` (recording-only derivative, magic
  51901, ledger always on, NO orders ever sent — OrderSend stubbed; separate
  hash `2BB7831A…`). To be attached to an XAUUSD(.sc) M15 chart on the live or
  demo terminal by the owner; no live capital, no risk increase. Records
  intent + live bid/ask/spread at every event.

## 4. Gate schedule (frozen)
Purged-CV sign gate (18m / 5 folds / 5-day embargo / Track-A / median>0),
evaluated **quarterly only** — baseline 2026-06-05: GATE_POSITIVE (+446, 5/5
folds). Next evaluation at the 2026-12-01 checkpoint. States:
GATE_POSITIVE / GATE_NEGATIVE / INSUFFICIENT_DATA. Gate changes never change
parameters. History: `output/fresh_research/forward/rfg_gate_history.csv`.

## 5. Regime monitoring (descriptive ONLY — no new gates, no threshold tuning)
Buckets frozen NOW from pre-holdout quantiles (2023-01→2026-06 daily closes):
- 20d realized vol (daily σ, %): LOW < **0.781**, MID, HIGH > **1.099**
- 20d return (%): DOWN < **−0.05**, FLAT, UP > **+3.79**
- Melt-up flag: 60d return > **+14.49%** (pre-holdout p80)
- Also recorded: ATR, session ranges, UEP event frequency, large-move counts.
Historical hypothesis under test: UEP performs materially better in
HIGH-vol/UP/melt-up buckets. Forward buckets are computed with these numbers,
never redefined on holdout outcomes.

## 6. Failure taxonomy (pre-registered)
- STRATEGY: signals execute faithfully; forward edge sign negative.
- EXECUTION: theoretical edge intact; fills destroy it (slippage far beyond
  historical p95 cohort).
- METHODOLOGY: gate positive while forward edge persistently negative
  (outcome C in §8) — a warning against RFG itself.
- DATA: forward feed materially differs (spread regime, conflation, clock).

## 7. Early invalidation (defined before observation)
- **P0**: holdout contamination; EA/build differs from frozen hashes; strategy
  rules changed; major data-integrity failure. → EXECUTION_INVALID, phase void.
- **P1**: Python↔EA signal mismatch; unexplained MT5/live divergence;
  unexpected feed behavior; order-handling defect. → halt, classify, document.
- Performance alone terminates early ONLY if 3m drawdown exceeds **2× the
  pre-registered p90 band (>19,200 pt)** — a risk boundary, not a verdict.

## 8. Checkpoint decision table (2026-12-01)
Answer the 12 pre-registered questions; assign exactly one status:
CONFIRMATION_SUPPORTIVE / CONFIRMATION_INCONCLUSIVE / CONFIRMATION_NEGATIVE /
EXECUTION_INVALID / METHODOLOGY_WARNING. RFG outcome cell: A gate+/edge+
supportive · B gate−/edge− kill-switch-supportive · C gate+/edge− methodology
warning · D gate−/edge+ false-negative flag. One 3-month observation = one
genuine trial, never over-interpreted. LIVE_READY is not assignable.
Checkpoint gauntlet critics: forward-data, execution, RFG, regime,
holdout-integrity, anti-post-hoc.

## 9. Ledgers (schemas initialized empty at pre-registration)
`output/fresh_research/forward/`: uep_forward_events.csv, uep_translation.csv,
execution_calibration.csv, regime_monitor.csv, rfg_gate_history.csv.
Monthly runs are MONITORING ONLY; no decisions between checkpoints.
