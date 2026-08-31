# CAPITAL_ROI_DD_REPORT — frozen UEP_v1 on USD 10,000 (2026-08-31)

**Everything below is HISTORICAL / SIMULATED** (frozen trade record: first
entry 2023-01-04 → last exit 2026-06-04 = **1,247 days ≈ 41.0 months**,
368 trades, Track-A costs). CAGR figures annualize over that span. Per the RFG tournament, return
magnitude is NOT a decision-grade forecast — historical ROI here is a
capital-normalization exercise, never an expectation. Forward-predictable
quantities remain only: trade count, win rate, DD band, edge sign.
Reporting layer only: strategy, parameters, protocol, holdout untouched
(the forward monitor's hash check still passes).

Machinery: `scripts/fresh_capital_report.py` (CLI: `--capital`, `--lot`,
`--risk-pct`, `--leverage`), 9 automated tests (`tests/test_capital_report.py`).
Economics: measured $1.00/point/1.0-lot, vol 0.01/0.01/100 (MT5-exact floor
normalization, below-min ⇒ trade skipped and counted), margin at 1:500.
Stops for risk sizing = the frozen 4×ATR14-prior distance recomputed per
trade. Equity: both closed-trade BALANCE and bar-close MARK-TO-MARKET curves
(M2M DD is genuinely computed from bars, not invented). MC = 10,000 seeded
paths (order reshuffle + 5% omission + empirical stop-slippage).

## THE $10,000 SUMMARY TABLE (HISTORICAL/SIMULATED)

| Sizing | Net Profit | ROI | CAGR | End Equity | Max DD $ | Max DD % (bal / M2M) | Ret/DD | WR | PF | Worst Mo | Best Mo | P(DD>20%) MC | P(eq≤80%) MC |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 0.01 lot | $1,205 | 12.1% | 3.4% | $11,205 | $144 | 1.4 / 1.5% | 8.3 | 0.54 | 1.63 | −0.8% | +4.5% | 0.0% | 0.0% |
| 0.05 lot | $6,026 | 60.3% | 14.8% | $16,026 | $722 | 5.9 / 6.3% | 8.3 | 0.54 | 1.63 | −4.0% | +18.9% | 0.05% | 0.01% |
| 0.10 lot | $12,053 | 120.5% | 26.1% | $22,053 | $1,445 | 10.9 / 11.4% | 8.3 | 0.54 | 1.63 | −7.5% | +31.5% | **24.1%** | 0.85% |
| 0.25% risk | $652 | 6.5% | 2.1% | $10,652 | $318 | 3.1 / 3.2% | 2.1 | 0.54 | 1.31 | −1.8% | +2.1% | 0.0% | 0.0% |
| 0.50% risk | $1,988 | 19.9% | 5.5% | $11,988 | $618 | 5.9 / 6.0% | 3.2 | 0.53 | 1.37 | 0.0% | +4.5% | 0.0% | 0.02% |
| 1.00% risk | $5,238 | 52.4% | 13.1% | $15,238 | $1,264 | 11.3 / 11.5% | 4.2 | 0.54 | 1.41 | −8.1% | +9.8% | 0.16% | 0.02% |

Margin: OK everywhere (peak usage $108 at 0.10 lot vs $10k — leverage is
never the constraint). Positive months 62–74%; median month +0.08…+1.73%.

## Key structural findings

1. **$10k is min-lot-constrained for risk-based sizing.** At 0.25% risk,
   **71/368 trades (19%) were unsizeable** — and because skips concentrate in
   the high-ATR era, that model's last executable trade is **2026-01-20**
   (36.5 of the 41 months): it effectively stopped trading exactly when the
   2026 vol regime arrived (raw volume < 0.01 lot on
   wide-ATR stops) and 0.50% skipped 9 — the executed subset differs from
   the strategy, degrading PF to 1.31–1.37. Risk-based sizing at $10k only
   expresses the full strategy from ~1% risk upward. Fixed-lot models trade
   all 368.
2. **Fixed lot vs risk-based is the classic trade-off**: fixed 0.10 rides
   the vol expansion (its USD risk grows with ATR — hence Ret/DD 8.3 but
   P(DD>20%) 24%); 1% risk normalizes per-trade loss (MC p95 DD 13.3% vs
   26.1%) at the cost of ~half the historical ROI.
3. **Top-5 drawdowns (0.10 lot)**: worst USD $1,445 (Jun→Oct 2025, 134 days);
   worst RELATIVE 10.9% over the 2023-05→2024-07 flat regime (**423 days,
   deepest and longest — the regime warning in capital form**); an
   **open, unrecovered** $886 DD at data-end (May-Jun 2026). Full table in
   `drawdowns.csv`.
4. **MC risk-of-ruin** (all models): P(end < start) ≈ 0, P(eq ≤ 50%) = 0 on
   resampled history — but this resamples a favorable era; it is a
   robustness statement about the sample, not safety.
5. **Capital required for DD targets (0.10 lot)**: 10% → ~$14.4k;
   15% → ~$9.6k; 20% → ~$7.2k (historical-max-DD scaling; fixed-lot DD is
   size-linear).

## Survivability classification (historical evidence only — NOT a deployment recommendation)

- **Historically survivable / conservative**: 0.01 lot, 0.05 lot, 0.50% risk
  (max DD ≤ 6%, MC P(DD>20%) ≤ 0.05%).
- **Aggressive but historically tolerable**: 1.00% risk (11.3% max DD, MC
  p95 13%, tail contained); 0.10 lot **on ≥ $14k** (at $10k it is a
  borderline case — see below).
- **Unsuitable at $10k as configured**: **0.10 lot at exactly $10k** if the
  owner's tolerance is <20% DD (MC says 24% chance of exceeding it, p99 DD
  31%); **0.25% risk at $10k** — not because of risk, but because the min-lot
  floor silently unselects 19% of trades and changes the strategy actually
  traded.

## Forward reporting

The same layer runs unchanged on forward trades
(`--trades <forward_csv>`); forward ROI/DD will be reported at the 2026-12-01
checkpoint without aggressive annualization of the small sample.

Outputs: `output/fresh_research/capital/{capital_summary, sizing_comparison,
monthly_returns, quarterly_returns, drawdowns, monte_carlo_capital,
capital_required_by_dd_target}.csv` + `report_10k.txt`.
