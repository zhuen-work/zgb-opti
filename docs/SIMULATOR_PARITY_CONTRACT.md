# SIMULATOR_PARITY_CONTRACT — CFX-XAU-v1.0.0-screen

Defines the behavior the eventual MQL5 EA must reproduce to be considered
equivalent to the Python simulator (`cfx_sim`). The normative strategy source
remains `docs/STRATEGY_SPEC.md`; this contract pins the implementation-defined
details both sides must share. Parity gate (spec §9.5): ≥90% trade match on
(entry bar, direction, SL, TP within 1 tick); every mismatch adjudicated.

**2026-08-16 hardening pass**: the five formerly implementation-defined rules
(§2 merge/liquidity pairing, §4 side-sanity + BOS consumption, §7 evaluation
order, §9 sizing ATR reference) are now normative spec text (STRATEGY_SPEC.md
§2.5, §2.6, §4.1, §4.9.3, §4.10, §9.2) — this contract restates them for the
EA implementer but no longer originates them. The §9.2 warm-up rule also
applies: the EA's tester runs must preload ≥30 trading days before any counted
span, and pre-span trades are excluded from parity comparison.

## 1. Bars and timestamps
- M1 bars are keyed by **open time** in server time (fixed offset UTC+3,
  `Inp_ServerUTCOffset`); a bar's knowledge time = `open + 1 min`.
- HTF buckets (M15/H1/H4) align to **server midnight**; D1 = server calendar
  day. An HTF bar becomes knowable at its **bucket end time** (`open + tf`),
  regardless of data gaps inside the bucket; consumers see it at the first M1
  close ≥ that time. MQL5 `iTime`-based bars must be mapped to this convention.
- Ambiguous/nonexistent local timestamps in source data are rejected, never
  guessed.

## 2. Pivots
- Swing high at bar t (L,R): strict `>` over L left bars, non-strict `>=` over R
  right bars (mirror for lows). The FIRST bar of an exact equal pair is the
  pivot.
- `confirm_time = close_time(t + R)`. No rule may consume a pivot before its
  confirm_time; pivots are never backfilled into earlier decisions.
- Merge (§2.2): new structural pivot within `MinStructDist×ATR` (ATR at the NEW
  pivot's confirm time) of the previous same-side structural pivot → the more
  extreme price survives (tie → earlier bar), prospectively. Non-survivors stay
  in the raw pivot stream, which is what **liquidity pools pair from** (EQ
  highs/lows are usually exactly the pivots that merge structurally).

## 3. ATR
- Wilder ATR(14) per TF, seeded with the arithmetic mean of the first 14 TRs
  (TR[0] = high−low of bar 0).
- Reference for any rule applied to bar t = ATR value at close of **t−1**
  (anti-self-reference). Exception by spec §4.10: the SL buffer and MaxStop
  bound use the ATR value at the close of the **confirmation (signal) bar**
  itself, since sizing happens after that close.
- Rules requiring ATR are inactive during warmup (no signals, no structure
  breaks).

## 4. Structure engine
- States BULL/BEAR/NEUTRAL per §2.4; ranging override (§2.7) reports NEUTRAL
  and suppresses break processing while active; internal state is retained.
- BOS gating: a pivot already consumed by the last break cannot re-trigger
  (pivot must have confirmed after the last break, or lie beyond the last
  broken level by > margin).
- Protected levels re-derived at every bar close from pivots confirmed by then,
  over the interval (previous break close, last break close); carried forward
  when the interval is empty; **side-sanity guard**: a carried protected low ≥
  the last break close (or high ≤ it) reads as ABSENT until a real pivot lands
  in the interval (prevents stale-level CHoCH ping-pong).
- CHoCH leg metrics (§2.8): leg = protected level − state extreme of the
  reversed leg; prior_bos = BOS count of the reversed state.
- An opposite-direction *base* CHoCH event (pre-quality-filter) invalidates a
  live setup at POI_TAPPED or later (spec §4.4(c) as implemented).

## 5. Liquidity
- Pools: EQH/EQL from consecutive same-side **raw** M15 pivots within
  0.10×ATR(M15); Asia H/L frozen at window end; killzone H/L registered at
  window end; PDH/PDL at server-day rollover. Pool deactivated by an M15 body
  close beyond its level.
- Sweep lifecycle per §4.3 at M1 closes; over-penetration (>3×ATR) voids the
  pool; rejection-window expiry spends it; extreme = the raid's wick extreme
  over penetration bars; one sweep feeds at most one CHoCH (consumed at
  binding).
- A sweep may pre-date the POI tap; it satisfies LIQUIDITY_EVENT while its
  rejection close is within `SweepToChochBars` of the current close.

## 6. POI engine
- Formation only from closed HTF bars (M15/H1); projection to M1 = static price
  band; the forming HTF bar never contributes.
- Taps counted at M1 close via OHLC overlap (`low ≤ top && high ≥ bottom`),
  never per tick. Same rule defines killzone-level "revisit".
- FVG: 3-closed-candle rule, min-gap = max(30 gp, 0.3×ATR), middle-body filter;
  shrink-on-partial-fill toward the far edge; wick through far edge → FILLED;
  body close through far edge (state ACTIVE or FILLED) → original FVG INVALID +
  an iFVG of the opposite direction over the ORIGINAL band. POIs created during
  an M1 close are not processed until the next bar. iFVG dies on body close
  back through its own far edge (direction-correct).
- OB: last opposite candle/cluster (≤3) before an impulse (≥2×ATR travel within
  ≤3 bars) that produced a structural break on that TF; invalidated by own-TF
  body close through the distal edge.
- Eligibility: direction match, ACTIVE, age ≤ max, freshness (TRC taps=0, SOL
  ≤1), distance ≤ 5×ATR(M15) from price. Ranking key, ascending:
  `(tf_rank[H1=0, M15=1, D1=2, session=3, M1=4], taps, type_priority[OB=0,
  FVG=1, IFVG=2, SWEPT=3, KZ=4, PDHL=5], |price − zone mid|, formed_time)`.

## 7. State machine
- Exactly the §5 graph; transitions cascade within one M1 close (IDLE →
  BIAS_VALID → POI_ARMED can happen in a single step; tap+sweep on the same bar
  reach LIQUIDITY_EVENT in that step; the CHoCH bar itself transitions
  CHOCH_CONFIRMED → WAITING_FOR_RETEST).
- The CHoCH bar can never satisfy its own retest; earliest confirmation is
  bar C+1; the retest bar and the confirmation bar may coincide.
- Duplicate protection: a CHoCH event key `(direction, choch close time)` binds
  at most one FSM lifecycle ever, checked at binding; `signal_id =
  mode|dir|choch_time|poi_id` never re-fires; INVALIDATED cannot resurrect a
  setup.
- Level-invalidation ordering note: with frozen defaults the §4.4(a) buffer
  (0.10×ATR) binds before the §4.9.3 max-depth rule (0.75×ATR); a deep close
  logs `RC_INVALIDATED_LEVEL`. `RC_RETEST_TOO_DEEP` is reachable only if the
  buffer is widened (tested with an override).

## 8. Reason codes and logging
- The `RC_*` enum in `fsm.py` (31 codes incl. `RC_POSITION_EXISTS`, an A10
  extension) is normative; every terminal setup carries exactly one code.
- The decision CSV schema (`decisions.py FIELDS`, `;`-delimited) is the parity
  fixture format; `atr_m1/atr_m15` columns hold the t−1 reference values.

## 9. Orders, fills, results
- Entry: market at the first available event after the confirmation close (bar
  mode: next M1 open; tick mode: first tick). Bars are BID; ask = bid + spread;
  buys fill at ask, exit at bid (sells mirror).
- Guards at fill: spread ≤ `MaxSpread_Points`, |fill-side − expected| ≤
  `MaxEntrySlip_Points` (violations CANCEL the setup — never chase).
- Volume: floor to `volume_step`, clamp [min, max]; skip below min or when
  realized risk > `RiskOvershootMax` × intended (never round up).
- SL = anchor − 0.5×ATR(signal) − spread (buy; mirror sell), where anchor =
  min(sweep extreme, retest extreme). Bounds: ≥ max(150 gp, broker stops
  level), ≤ 4×ATR(signal). TP = fill ± `TP_R` × stop distance.
- Bar mode is CONSERVATIVE: SL-and-TP inside one bar resolves SL-first and
  counts the ambiguity; with `require_ticks_for_verdict` any ambiguity ⇒
  INVALID_RUN. Gap through SL fills at the gapped open (worse). Tick mode
  resolves in tick order.
- result_r = result_money / planned risk_money (commission included in money,
  excluded from the risk denominator).
- Points convention: all `*_Points` are 0.01 gold-points; digits 2 → ×1,
  digits 3 → ×10, anything else refuses to run.

## 10. Golden fixtures
`cfx_sim/tests/golden/` holds `golden_bars.csv` (deterministic synthetic M1
series, 42 weekdays, engineered final-day TRC long), `golden_decisions.csv`
(expected decision log), `golden_summary.json` (expected trades + hashes,
config hash of the frozen golden config). The MQL5 EA, fed `golden_bars.csv`
through the tester with the same config, must reproduce: the single final-day
LONG trade (entry at the 16:23 bar open, exit TP, +2.0R) and the same terminal
reason-code sequence. `python -m cfx_sim.cli golden` regenerates and verifies.
