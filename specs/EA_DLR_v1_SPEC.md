# EA_DLR_v1_SPEC v1.0 — Downside Liquidity Reversion

Inherits specs/EA_COMMON_EXECUTION_SPEC.md v1.0 (clock, sessions, orders, guards, sizing, restart, costs).

## Market hypothesis (H01+H04 merged, falsified-and-survived)
Sharp single-bar down-spikes (> kATR x ATR14) and first breakdowns through the
prior-day low overshoot: forced liquidation meets dip demand in the current
gold accumulation regime; price mean-reverts upward over ~4h. Shorting these
events lost money 2024-26. Excess +153/+147pt. REGIME-SCOPED: fails at H4
scale over 2018-24 (H14) - the quarterly gate is the kill-switch.

## Signal construction
- Trigger A (spike): open[t] - close[t] > kATR * ATR14[t-1] (down bar body).
- Trigger B (breakdown, if usePDL): first M15 close of the day below the
  prior server-day low (close[t] < PDL and close[t-1] >= PDL; once per day).
- EVENT at close of bar t if A or B. Long-only.

## Rules
Entry/stop/exit per common spec (stop below entry).

## Parameters (4 meaningful)
| param | default | coarse grid |
|---|---|---|
| kATR | 2.5 | 2.0 / 2.5 / 3.0 |
| usePDL | true | true / false |
| holdBars | 16 | 8 / 16 / 32 |
| stopATR | 4.0 | 3.0 / 5.0 |
Fixed: MaxSpread 60pt. Magic 52001.

## Execution translatability: MEDIUM
Enters immediately after fast down moves (spread/volatility elevated at
entry); bar-close basis avoids tick-chasing; stop >= 3xATR; no modifications.

## Failure modes
A genuine bear leg turns dips into trends (2023 flat, H4-scale negative);
entry-time volatility inflates realized slippage vs calm-market cohorts.
