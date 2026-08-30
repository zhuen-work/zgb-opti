# EA_COMMON_EXECUTION_SPEC v1.0 — shared execution contract for UEP/DLR/PDC

This file + the per-EA spec are the CANONICAL sources of truth. Python and
MQL5 are independent implementations of these documents (Phase-1 discipline).

## Clock, data, sessions
- All times are MT5 SERVER clock (NY-pegged UTC+2/+3; audit invariant).
- Signal timeframe M15; signals evaluated at BAR CLOSE; a signal at the close
  of bar t acts at the OPEN of bar t+1 (market order).
- No new entries when server time is in [23:45, 01:15] (rollover + the
  measured 01:00–01:01 no-trade minute), or when hour==1 and minute==0.
- Friday: no new entries after 20:00; any open position is closed at the
  first bar-open at/after 23:30 Friday (no weekend holds — outside hypothesis
  scope and gap evidence).

## Orders
- Entry: market, IOC, deviation effectively unlimited; SL attached to the
  entry request (absolute level from the request quote per ExecLabSpec-1.3).
- Protective stop: level = entry_ref − sATR × ATR14(M15) for longs (all three
  EAs are long-only), where ATR14 is Wilder-free simple TR mean over the 14
  closed bars BEFORE the entry bar (causal, gauntlet rule atr[i−1]).
- Exit: (a) stop hit (server-side), else (b) time exit — market close at the
  open of the (holdBars+1)-th bar after entry, else (c) Friday cutoff above.
- No TP, no trailing, no break-even, no order modifications after entry
  (minimizes modification/freeze-level surface — execution-translatability
  by design).
- One position maximum; signal events while a position is open are IGNORED
  (no re-entry, no scale-in). Cooldown: none beyond this.
- Re-entry after exit: next qualifying event (no same-bar re-entry).

## Guards (all logged with retcodes)
- Spread guard: skip entry if current spread > 60 pt (≈2.5× median 24).
- Volume: normalized to SYMBOL_VOLUME_STEP (floor), min-checked.
- Price normalization to tick size; stops-level (20 pt) never binding at the
  configured stop distances (≥3×ATR ≫ 20 pt) — checked anyway, INVALID_STOPS
  aborts the entry (no retry).
- Retry policy: NONE except the ExecLab-measured cases (INVALID_VOLUME →
  floor once; INVALID_FILL → IOC↔RETURN once). All logged.

## Sizing
- Fixed lots input (default 0.10). Risk-based sizing is deliberately out of
  scope this phase (candidates are evaluated per-trade in points).

## State / restart
- Position ownership by magic number. On init, an existing position with the
  EA's magic is ADOPTED: bars-held reconstructed from POSITION_TIME vs
  server clock; stop verified present (re-attached if missing, logged).
- No other persistent state exists (signals are recomputed from closed bars).

## Costs (research Track A)
- Round-trip cost 38 pt (tester-real: API spread 24 + 2×7 markup) charged at
  exit in Python; MT5 carries its own spread naturally.
- Live-stress (Track B) uses measured cohort slippage distributions on stop
  exits and adverse-delay scenarios — never spread widening.

## Instrumentation (production EA)
- OnInit logs: EA name/version, source hash tag, magic, terminal build,
  account mode, full symbol economics + constraint fields.
- Every OrderSend REQUEST/RESULT logged with retcode; every exit with reason.
- Event ledger CSV (Common\Files) in the ExecLab column format for parity.
