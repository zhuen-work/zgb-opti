# 03 — Comparison and Open Questions

Companion to `01_VIDEO_RESEARCH_AUDIT.md` (what the video did) and `02_INDEPENDENT_TRADING_RESEARCH_PLAN.md` (what we would do).

---

## 1. The ten most important insights

1. **The video's headline number is an in-sample backtest.** "$89,117" is S100's equity on $10k over the period the model could see. The pre-committed champions' hidden-year results are never clearly reported.
2. **Hiding files does not hide history from an LLM.** The hidden year (about Nov 2025 to Oct 2026) overlaps the training data of current models. For AI-generated strategies, only data after both the freeze and the model's cutoff is clean. The same applies to our 2026 gold data.
3. **The holdout was spent on selection.** The live demonstration used the hidden-year winner (S10, −67% IS / +83% OOS), and the creator then invited further "refinement". After that, nothing out-of-sample remains.
4. **The best of 200 is hard to tell from luck.** Under a zero-edge null, the expected best in-sample Sharpe from 200 independent strategies is about 1.2. The observed best was 1.44, against buy-and-hold's 1.16 (approximate; doc 01 §4.4).
5. **"Beat BTC in a −29% year" measures exposure, not skill.** Any part-time-flat strategy does that. Exposure-matched baselines are the right comparison, and the same trap exists in gold's 2024–26 melt-up for long-biased rules.
6. **The rank reversal is the real result.** The best backtest flopped and a backtest loser won. That is what ranking many similar strategies on one sample predicts, and it shows that the *selection procedure* needs validating, not only the strategies.
7. **On XAUUSD M5 at 0.01 lot, costs are first-order.** Measured spread (~$0.24 round trip) and stop-fill slippage tails (p95 ~$1.34 on FB_v1) are 5–20% of a typical risk unit. The video's 4-hour BTC setting hid this problem.
8. **M5 suits the sample-size problem, not the regime problem.** It yields hundreds of trades from 2024-10 to 2026, enough to estimate expectancy. All of those trades come from essentially one regime, so conclusions must be regime-scoped.
9. **Track B's main value is execution data.** Gold Ratchet's live stop-order fills on this broker are the best available calibration for Track A's cost model. Recovering its rules from logs is neither possible nor necessary.
10. **This repository's base rate argues for small, counted batches.** Roughly 1 forward candidate from about 17 recent hypotheses (FRESH and MSTE), and it is still unconfirmed. Width of search is not the bottleneck; discriminating power is.

---

## 2. Five most important improvements over the video's approach

| # | Video | Our approach |
|---|---|---|
| 1 | One historical holdout, inside the models' training period, then reused for selection | Purged CV for development, a *least-touched* internal fold used once, and **forward data after a hash-recorded freeze** as the only confirmation |
| 2 | 200 strategies, no multiplicity control, champion chosen by LLM narrative | Registered trial budget; selection by pre-declared plateau rule; winner must beat the **95th percentile of a best-of-batch mining null** on exposure-matched random entries |
| 3 | Buy-and-hold as the benchmark | Exposure-matched always-long, random entry, the simplest family member, and an **ablation** of the hypothesis's novel component |
| 4 | Fees and slippage "factored in" (values unknown); Pine port parity unverified | Measured broker costs, stress to break-even, **trade-level Python↔MT5 Model-4 parity**, and live costs from Track B fed back into the model |
| 5 | "Forward test a few months, then scale" | Pre-registered forward bands (count, win rate, drawdown, sign), execution checks, retirement triggers calibrated by bootstrap and CUSUM, and real capital framed as a 0.01-lot execution experiment |

---

## 3. Five biggest unresolved technical questions

| # | Question | Why it matters | How to resolve |
|---|---|---|---|
| **Q1** | Should development use real ticks from 2024-10-16 → 2025-12, beyond the stated 2026 focus? D-09 keeps FB/ORB 2026-only. | 2026 alone gives 8 unsealed months of one regime. Pre-2026 ticks add regime contrast but may describe a different market. | **Owner decision.** Recommended: yes for new Track A cards, with 2026 reported as the primary stratum. D-09 stays as it is for FB/ORB. |
| **Q2** | May Track B's tester-twin runs (fixed binary, no selection) and one logged evaluation of frozen Track A specs use data ≥ 2026-09-01? | D-02 seals that data for FRESH. A twin of the demo period needs those dates. | **Owner decision.** Recommended: allow it through the guarded, logged path. It must never feed selection. |
| **Q3** | How closely do Vantage demo fills match live fills for pending stop orders at 0.01? | If demo fills are idealised, the demo phase cannot validate execution, and micro-live becomes the first real test. | Run the same EA on demo and on micro-live over the same weeks and compare slippage distributions. |
| **Q4** | Does the FRESH engine support M5 with trade-level parity? How much does the tester's feed (spread ~+7 pt/side vs live; ~5% generated minutes; no pending-fill delay) bias tight-stop strategies? | Tight-stop M5 strategies are the most sensitive to exactly these differences. | Engine check in P0. Compare tester and demo/live trade by trade for Gold Ratchet (Track B). |
| **Q5** | Why do multi-day-extreme stop-entry breakouts (Gold Ratchet) look profitable in the tester when session-range breakouts failed here (D-16, D-06)? | Either there is a real, specifiable effect (level choice, $2 stop, seconds-long holds, lock exit) or a tester fill artefact. These lead to very different research directions. | Track B live-versus-tester execution first. Then, if warranted, one pre-registered Track A card with an ablation. |

---

## 4. Preferred implementation and simpler alternatives

**Preferred:** doc 02. Track B execution measurement starts first. Track A runs as at most 8-hypothesis, counted batches through the existing FRESH pipeline, with three small additions: a registry, a common ledger schema and a statistics module. Forward data is the only confirmation.

| | **S0: Video-style** (generate ~100+, pick best) | **S1: Simplest** (Track B only, plus at most 1–2 textbook rules with no parameter search) | **Preferred** (counted small batches) |
|---|---|---|---|
| False-discovery risk | High | Lowest | Low, controlled by the null |
| Infrastructure to add | Little | None beyond a Track B logger | Registry, schema, statistics module |
| Time to first evidence | Fast (but misleading) | Fast for Track B; textbook rules go straight to forward | Track B equally fast; Track A slower |
| Chance of finding a new edge | Looks high, actually low | Low | Low to moderate |
| What a failure teaches | Little: cannot tell bad ideas from bad luck | Execution facts only | Execution facts plus calibrated negative results per hypothesis |
| Main weakness | Selection on noise | Explores almost nothing | More process; still regime-bound |

**Honest assessment.** The preferred approach is only modestly more complex than S1. The extra machinery mostly pays for itself by making negative results trustworthy. **If batch 1 produces no G4 survivor, collapse to S1.** Fewer strategies, less AI and more deterministic testing are the better default under this repository's base rate.

---

## 5. What to avoid

- Selecting, refining or "improving" a strategy after seeing its holdout or forward results.
- Treating any 2026 history as unseen when an LLM generated the idea.
- Ranking many strategies on one period and trading the top one.
- Buy-and-hold or zero as the only benchmark in a strongly trending market.
- Tuning Python until it matches MT5 P&L (D-11), or accepting aggregate parity in place of trade-level parity.
- Trusting tester profit factors from tight-stop scalpers without live fill data.
- Cloning or decompiling Gold Ratchet, or retuning its inputs on in-sample data.
- Grid, martingale or averaging-down designs on a $500 account.
- Hard profit targets or drawdown limits presented as scientifically derived. Thresholds come from each strategy's own bootstrap distribution and are recalibrated.
- New infrastructure (databases, servers, dashboards) beyond the three small pieces named in doc 02 §9.

---

## 6. Evidence thresholds and what would change the recommendation

### 6.1 Moving between stages (starting policies)

| Transition | Evidence required |
|---|---|
| Research → demo | Passes G2–G4: beats the mining null and its ablation; survives cost and parameter stress; zero unexplained Python↔MT5 trade-level mismatches; frozen with hashes and expectation bands |
| Demo → micro-live (0.01, $500) | Pre-registered forward count reached; count, win rate, drawdown and sign inside bands; execution metrics within the cost model; owner accepts losing the full micro-live amount |
| Beyond micro-live (any size increase) | Live trades sufficient for a day-block bootstrap CI on net expectancy that excludes zero after real costs; live-versus-tester execution gap classified and inside the break-even margin; results spanning more than one regime bucket; no retirement trigger fired |

### 6.2 Evidence that would change this recommendation

| Observation | Change |
|---|---|
| UEP_v1's 2026-12-01 checkpoint returns METHODOLOGY_WARNING or EXECUTION_INVALID | Revise the validation method before any Track A batch |
| Track B live slippage on stop entries far exceeds tester values | Deprioritise tight-stop M5 hypotheses; move Track A toward wider stops and longer holds |
| Track B live results match the tester closely over the pre-registered count | Raise confidence in the tester for this order type; Q5 becomes a priority Track A question |
| Mining nulls come out much stronger than expected (high best-of-null) | Shrink batch size, or abandon parameter grids in favour of single pre-specified rules (S1) |
| Two consecutive Track A batches with no survivor | Stop discovery and report the null result; keep only execution research and existing candidates |
| Access to a second broker's feed, or pre-2024 real ticks | Add cross-broker and cross-regime validation; relax the regime-scoping caveat if results hold |
