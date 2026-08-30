# EA_PDC_v1_SPEC v1.0 — Prior-Day-High Continuation

Inherits specs/EA_COMMON_EXECUTION_SPEC.md v1.0 (clock, sessions, orders, guards, sizing, restart, costs).

## Market hypothesis (H03, falsified-and-survived with regime flag)
The first M15 close above the prior server-day high draws follow-through
(participation expansion + stop fuel above the visible reference). Excess
+179pt/4h (CI90 [15,371]) but 2023-24 excess was NEGATIVE - this is a
2025-26 high-vol-regime effect so far, carried by the quarterly gate.

## Signal construction
- PDH = prior server-day high (from M15 highs of the previous trading day).
- EVENT at close of bar t iff close[t] > PDH + buf AND close[t-1] <= PDH + buf,
  at most once per server day. buf = bufATR * ATR14[t-1]. Long-only.
AMENDMENT v1.1 (parity finding 2026-08-30): the once-per-day budget is
consumed by the day's FIRST qualifying crossing regardless of position
state (a crossing ignored because a position is open still consumes the
day). Later same-day re-crossings never fire.

## Rules
Entry/stop/exit per common spec.

## Parameters (3 meaningful)
| param | default | coarse grid |
|---|---|---|
| bufATR | 0.0 | 0.0 / 0.1 |
| holdBars | 16 | 8 / 16 / 32 |
| stopATR | 4.0 | 3.0 / 5.0 |
Fixed: MaxSpread 60pt. Magic 53001.

## Execution translatability: MEDIUM
Level-crossing entry one bar after the break (no resting-order chase - the
Phase-0 ORB fill lesson); no modifications.

## Failure modes
Range regimes: 54% of PDH breaks fail; the edge lives in the followthrough
tail. Most regime-dependent of the three (2/4 years) - weakest prior,
explicitly flagged.
