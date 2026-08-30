# EA_UEP_v1_SPEC v1.0 — Upside Extension Persistence

Inherits specs/EA_COMMON_EXECUTION_SPEC.md v1.0 (clock, sessions, orders, guards, sizing, restart, costs).

## Market hypothesis (H02, falsified-and-survived)
When XAUUSD first extends above +zThr standard deviations of its trailing
24h (zLen-bar) mean, short-horizon drift continues UPWARD (momentum herding,
short-covering; no upside anchor). Fading this move lost money every year
2023-26; excess +249pt/4h (n=674, CI90 [66,461]).

## Signal construction
- zLen-bar rolling simple mean M and std S of M15 closes (closed bars only).
- z[t] = (close[t] - M[t]) / S[t].
- EVENT at close of bar t iff z[t] > zThr AND z[t-1] <= zThr (first crossing).
- Long-only.

## Rules
- Entry: market at open of bar t+1 (common spec gates apply).
- Stop: entry_ref - sATR * ATR14 (common spec).
- Exit: time exit after holdBars M15 bars, else stop, else Friday cutoff.

## Parameters (4 meaningful)
| param | default | coarse grid |
|---|---|---|
| zLen | 96 | 64 / 96 / 128 |
| zThr | 2.5 | 2.0 / 2.5 / 3.0 |
| holdBars | 16 | 8 / 16 / 32 |
| stopATR | 4.0 | 3.0 / 5.0 (4.0 center) |
Fixed: MaxSpread 60pt, Friday/rollover per common spec. Magic 51001.

## Execution translatability: LOW-MEDIUM
4h median hold; entry after bar close (no chase); no modifications; stop
distance ~4xATR (>=400pt typical) >> p95 slip 117pt.

## Failure modes
Blow-off tops; regime end of the macro bid (2023 was flat). Policed by the
quarterly RFG gate.
