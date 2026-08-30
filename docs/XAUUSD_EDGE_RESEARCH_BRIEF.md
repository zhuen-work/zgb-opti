# XAUUSD_EDGE_RESEARCH_BRIEF — Phase A market study (2026-08-30)

Evidence base: M15 2023-01→2026-06-05 (81k bars), H4 2018+, D1 2009+, ticks
2026-02→08 for execution conditions. Server clock throughout (Asia 01–09,
LDN 10–15, overlap 15–18, NY-late 18–23; 15:30 = US-data minute). All
pre-holdout; loads guarded. Machine outputs: `edge_study.json` (43 blocks),
`edge_hourly.csv`. Conditional forward distributions (mean/median/quantiles/
p_pos/MFE/MAE at 1–8h horizons), per-year consistency, ATR normalization
where stated. **The unconditional 4h drift is +49 pt (2023-26 bull beta) —
every conditional claim below is quoted as EXCESS over that baseline.**

## 1. The dominant structural fact: directional asymmetry

The market's clearest behavior is not trend or reversion per se — it is that
**downside and upside behave differently**:
- **Down-spikes revert.** After a >2.5×ATR down M15 bar, forward 4h excess is
  +153 pt (n=224, p_pos .571); after a first close below the prior-day low,
  +147 pt (n=329). Shorting these events lost money in 2024, 2025 and 2026.
- **Upside extension persists.** Fading a first move above +2.5σ of the 24h
  mean LOSES every year 2023–26 (−48/−154/−94/−2404 pt). Staying long earns
  +249 pt excess/4h (n=674) — the most year-consistent effect found.
- The mirror trades (H4-scale dip-buying over 2018-24, oversold bounces
  2023-24) fail — the asymmetry is regime-scoped (see §6).

## 2. Time structure

- Session drift means are small vs their dispersion (Asia +220/LDN +74/
  OVLP −85/NY-late +84 pt on σ ~1,500-2,800). Session-to-session sign
  persistence 0.50–0.53 — essentially none.
- Day-of-week: Tuesday's mean (+362 pt, p_pos .58) is the only standout and
  failed falsification (excess vs daily baseline is negative).
- **Overnight vs intraday: the entire 2023-26 uptrend accrued intraday**
  (+279 pt/day) — overnight carries ~0 (+3 pt). Yet "long intraday only"
  UNDERPERFORMS raw beta by −156 pt/day (timing costs beat the split) —
  tested and killed honestly (H13).
- **Fri→Mon gap: mean −149 pt (p_pos of down-gap .552, n=174)** — a real
  weekend risk-discount pattern, but fold-unstable (RFG gate FAIL) and
  gap-risk-heavy; parked as research-only.

## 3. Volatility

- Strong clustering: daily-range autocorr 0.78 (lag1), 0.56 (lag5). Vol is
  the most predictable object in this market — useful for gating/sizing, not
  direction.
- **Compression does NOT reliably precede expansion here**: a compressed day
  is followed by a normal-range day (median 3,775 vs 3,457 all-days — the
  1.85× "expansion" is mean reversion of range, matching the base rate); a
  compressed Asia session precedes a *below-normal* LDN (1,190 vs 1,517 pt
  median) — compression persists intraday. Classic NR/coil setups tested
  weakly (n=73, 2/4 years) and were rejected.

## 4. Breakout structure

- **Prior-day-high break (long)**: +179 pt excess/4h (n=433, CI90 [15, 371])
  but 2023/24 excess was negative (−67/−54) — the effect is a 2025-26
  high-vol-regime phenomenon so far. Retained with an explicit regime flag.
- Prior-day-LOW break: shorting it loses (see §1); *fading* it gains — the
  breakdown is the trap.
- Asia-range breaks in LDN: ~zero conditional effect either side (killed).
- Failed-PDH-break fades: sign flips across years (killed). Failed-break
  rate is 54% — breaks fail often, but the failures are not tradeable.

## 5. Mean reversion

- Only the down-spike form works (§1). Oversold z<−2.5 bounces: +66 pt excess
  with neighbor-instability and 4.6× top-5 concentration — killed.
- Big-day next-day continuation/retracement: noise (+360 gross on n=70,
  p_pos .514).

## 6. Regime honesty (the caveat that governs everything)

2023 was flat-to-hostile for every effect above; 2025-26 (the vol explosion)
supplies most of the magnitude. The down-spike reversion does NOT generalize
to H4 scale over 2018-24 (−286 pt excess — decisively negative). Conclusion:
the tradeable asymmetries are properties of the **current high-participation
gold regime**, not eternal structure. This is exactly what the frozen RFG
protocol is designed to police: quarterly sign-gate re-checks, no magnitude
forecasts, and forward-holdout confirmation before any trust.

## 7. Execution conditions

- Median spread by hour: 23.5–27.5 pt — flat across the day (slightly wider
  in Asia). No hour is execution-prohibitive at Track-A costs.
- Session-open minute (01:00) and 15:30 news bursts carry phantom-print risk
  (data audit) — bar-close logic on M15 avoids the worst; entries triggered
  BY the 15:30 bar itself are flagged in any spec using them.
- Live slippage evidence (Phase 0): SL fills slip p50 17/p95 117 pt,
  cohort-dependent; strategies below ~150 pt/trade gross edge need explicit
  slippage-survival proof. The three surviving concepts run 100–250 pt
  excess/trade at 4h horizons — MEDIUM-to-LOW sensitivity.

## 8. What Phase B/C did with this

14 hypotheses registered (`hypothesis_registry.csv`), all falsification-tested
(`hypothesis_falsification.csv`, baseline-netted, weekly-block bootstrap,
per-year consistency, neighbor perturbation, concentration; multiple-testing
ledger kept). 8 killed, 1 merged, 5 concepts screened through the frozen RFG
gate (`shortlist_rfg_check.csv`): 3 passed on every variant tested, 2 failed.
See EA_DISCOVERY_REPORT (MVP section) for the recommendation.
