# EA_DISCOVERY_REPORT — evidence-driven discovery, final (2026-08-31)

Pipeline executed exactly as specified: market study (43 conditional-
distribution blocks) → 14 registered hypotheses → cheap falsification
(8 killed, 1 merged) → frozen-RFG shortlist screen (3 of 5 concepts passed)
→ full builds for 3 candidates (specs → Python → production MQL5 → Model-4
parity → execution stress → Monte Carlo → diversity) → 8-role critic
gauntlet → statuses. Multiple-testing ledger: **238 variants** across the
whole phase, 1 instrument, 2 timeframes. Holdout (≥2026-09-01) untouched
throughout (grep-verified, guard-enforced).

## Outcome: ONE candidate survives

**UEP_v1 — FORWARD_CONFIRMATION_CANDIDATE** (not "live ready"; no EA may be).
Upside-extension persistence: long on the first +2.5σ excursion of the 24h
mean, 8h time-exit, 4×ATR disaster stop, 4 parameters, no modifications
after entry. It is the only edge in this discovery cycle that survived:
the bull-beta null, a month-matched regime null (aggregate), a best-of-100
multiple-testing null, weekly/monthly/quarterly block-bootstrap CIs,
every leave-one-out exclusion (year, top month), all empirical slippage
stress scenarios (worst combined case +260 pt/trade, PF 1.46), and exact
Model-4 trade parity (25/25).

**Deployment framing (binding):** the edge is REGIME-SCOPED. Under the
month-matched null its excess excluding 2026 is ~0 (CI [−52, +150]);
70% of historical PnL sits in the 2025-08→2026-06 volatility regime and
top-5 weeks carry 74% of the excess. UEP_v1 is a bet that the current
high-participation gold regime persists — deployed ONLY with the quarterly
purged-CV sign-gate as an explicit kill-switch, expectations anchored to the
2023-25 base (~148 pt/trade descriptive, NOT a forecast), and shadow-phase
fill-latency monitoring (fast entry bars: a 60-second fill delay would
consume the edge; measured live entry accuracy of 7–10 pt does not).

**DLR_v1 — REJECTED.** Month-matched placebo p=0.64; all profit in 2025
(top-5 weeks 92%); 2026 net-negative while the gate showed five positive
folds through fold-boundary and embargo artifacts; parameter selection
drifted outside every falsified variant. Not rescued, per protocol.

**PDC_v1 — REJECTED.** Not an independent edge: 62% event overlap with UEP
carries all its excess and the UEP-exclusive remainder is significantly
NEGATIVE (−313 pt, CI90 [−522, −114]). Running it beside UEP would
double-count one exposure and add anti-edge trades. The breakout mechanism
story (level → participation) is falsified on this data.

Returning 1 candidate against a ~3 target is the honest result the brief
authorizes. C4 (weekend discount) and C5 (overlap short) remain
RESEARCH_ONLY (gate-failed, unmutated).

## What the discovery cycle learned (beyond the candidates)

1. The tradeable structure of 2023-26 XAUUSD is one phenomenon — upside
   extension in a melt-up regime — expressible through several triggers that
   are NOT independent edges. Diversification must come from other
   instruments/mechanisms, not more long-gold triggers.
2. The falsification framework needs a regime-matched null from the start
   (constant baselines flatter everything in trend regimes) — adopted for
   future cycles.
3. Frozen-protocol defects found in action (reported for the next protocol
   review, NOT changed mid-phase): the gate embargo deletes only end-of-fold
   trades (here: only losses, −30.4k pt across three gates); plateau
   selection degenerates to max-pick on small grids; an 18m gate window
   inside a single regime cannot certify regime robustness.
4. The SPEC→Python→EA→Model-4 chain works: 72/72 trade parity across three
   EAs at first full attempt, and the one divergence found (PDC once-per-day
   semantics) was a genuine spec ambiguity caught by the parity harness and
   resolved without touching results materially (−15.7 pt).

## Next phase (requires approval)

Shadow/forward confirmation of UEP_v1 on post-2026-09-01 data — the first
genuine test of both the candidate and the RFG methodology itself. Gate
re-check due 3 months after start. No live capital.
