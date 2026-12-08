# 02 — Independent Trading Research Plan (XAUUSD, MT5)

**Status:** plan only. No code, EA, setfile, backtest, broker connection or trade has been made or started.
**Fits within:** the repository's existing rules.
- Source-of-truth order: live → MT5 real-tick tester → raw ticks → Python (D-01).
- Sealed holdout for data ≥ 2026-09-01 (D-02).
- UEP_v1 is frozen and untouched (D-03).
- Only trade count, win rate, drawdown band and edge sign are forward-quotable (D-05).

**Labels:** *measured (repo)* = a recorded measurement in this repository. *External* = published literature or general knowledge. *Inference*, *hypothesis* and *unknown* as usual.

---

## 1. Research thesis

1. **The main risk is false discovery, not missed discovery.**
   - On XAUUSD M5 at 0.01 lot, execution cost is a large fraction of a typical stop.
   - The available tick history covers essentially one market regime.
   - A cheap generator (AI) can produce more candidates than the data can adjudicate.
2. **This repository's own base rate is low (measured, repo).**
   - FRESH tested 14 hypotheses, built 3 and produced 1 forward candidate, which is still unconfirmed.
   - MSTE_v1: 3 of 3 modules NO-GO.
   - Plain ORB's edge was a fill-model artifact.
   - FB-ML had no edge.
   - Plan for most hypotheses to fail. Size the search to what the data can test.
3. **Therefore, run a few mechanism-motivated hypotheses through a counted, deterministic pipeline.**
   - AI writes hypotheses, code and critiques. It never chooses winners.
   - Scripts apply pre-registered rules and decide.
   - The MT5 real-tick tester is the execution gate.
   - Forward data is the only confirmation.
4. **Observing a black-box EA is an execution-measurement exercise first and a behavioural study second.** It is never a rule-recovery project.

---

## 2. The environment's binding constraints

| Constraint | Value | Source | Consequence |
|---|---|---|---|
| Contract | Vantage `XAUUSD`: 2 digits, 100 oz/lot, min lot 0.01. At 0.01 lot a $1 price move = $1 P&L | measured (repo: Gold Ratchet tester report) | A $5 stop = $5 risk = 1% of $500 |
| Margin at 1:100 | 0.01 lot needs about $39–54 at 2026 prices of $3,900–5,400 | measured (repo) | $500 covers about 9–12 positions of 0.01 before free margin runs out (fewer with a safety buffer above the 20% stop-out level); risk, not margin, should bind |
| Sizing | 0.01 is both the start size and the broker minimum | given | No fractional sizing below 0.01. Risk per trade is set by stop distance alone |
| Spread | About 21–24 pt live (1 pt = $0.01/oz); about 38 pt in the tester's real-tick feed | measured (repo: D-08, FRESH) | Round trip about $0.24 per 0.01 lot live. The tester is spread-pessimistic |
| Slippage | Stop-entry fill slippage p95 about 134 pt on FB_v1 live. Gold Ratchet tester losses reached 4.5× its $2 stop | measured (repo) | **Execution cost is first-order for tight-stop M5 systems**: about 5–20% of the risk unit per trade |
| Real ticks | Broker-served from 2024-10-16. About 5% of minutes are still silently generated | measured (repo: MSTE) | Real-tick development window ≈ 2024-10-16 → 2026-08-31 |
| Holdout | Data ≥ 2026-09-01 sealed (D-02) | fact | Unsealed 2026 = Jan–Aug, 8 months |
| Clock | Server time New York-pegged, UTC+2/+3 | measured (repo) | All session and news joins need the documented clock model |
| Regime | 2023–26 gold structure ≈ one phenomenon: upside extension in a melt-up; shorting overbought lost every year | measured (repo: FRESH EA discovery) | Long-side results confound edge with trend beta |

### 2.1 Two consequences that shape everything else

**(a) The 2026 focus.** Eight unsealed months of one regime cannot certify durability. M5 strategies produce enough trades within 2026 (§7.3), so 2026 can stay the **primary evaluation stratum**. The 2024-10-16 → 2025-12-31 real ticks should be used for development and regime contrast, not discarded.
- D-09 (FB/ORB are 2026-only) remains in force unless the owner changes it.
- This is an owner decision (doc 03, Q1).

**(b) The researcher is contaminated.** Any LLM used here may have training data covering part of 2026; this plan's author has a June 2026 cutoff. Gold's 2026 path may therefore be partly "known" to the generator. Mitigations:
- Every hypothesis must state a mechanism.
- Jan–Jun 2026 results are treated as in-sample for AI-generated ideas.
- Forward data after the specification freeze is the only uncontaminated test.

---

## 3. Methodology overview

```
 G0  Hypothesis card registered (hash, trial budget)     ── AI drafts, human approves
 G1  Data + cost model frozen for the batch              ── deterministic
 G2  Python screen on development window, purged CV      ── deterministic
 G3  Robustness battery + mining null + ablation         ── deterministic
 G4  MQL5 port, MT5 Model-4 real ticks, trade-level parity ── deterministic + verifier
 G5  Freeze (hashes, expectation bands)                  ── deterministic
 G6  Forward shadow + demo                               ── time-bound, pre-registered
 G7  Micro-live at 0.01 (execution experiment)           ── owner decision
 G8  Monitoring and retirement                           ── deterministic triggers
```

Each gate is pass/fail on criteria written down before the data is seen. Failure at any gate ends that hypothesis version. A changed hypothesis is a new version with a new trial count.

---

## 4. Track A: new strategy discovery

### 4.1 Hypothesis generation

**Sources, in order of preference:**

1. **Market mechanisms with an identifiable counterparty or constraint.** For example:
   - Session-open liquidity.
   - Multi-day range extremes where stops cluster.
   - Volatility expansion after compression.
   - Post-release drift after scheduled US data.
   - Overnight range behaviour.
2. **Established families**, such as time-series momentum, breakouts and volatility filters, with published evidence (external). Check each against what this repository has already rejected:
   - Mean reversion on gold is dead.
   - Shorting overbought loses.
   - M15 session-range breakouts with H4 filter are NO-GO (D-16).
   - ORB is an artifact (D-06).
3. **Observed behaviour from Track B** (§5), admitted as at most one card per batch and flagged as selection-biased: we study that EA *because* its backtest looked good.

**AI's role.** Draft many cards, then filter them. Each card must:
- state its mechanism;
- not contradict `DECISIONS.md`;
- be testable on the available data;
- have an expected trade frequency high enough for §7.3.

The human owner approves the batch.

**Batch limits (starting policy).**
- At most **8 hypotheses per batch**.
- Each on a pre-declared coarse grid of at most **25 combinations**.
- That gives at most 200 registered trials, the same width as the video but counted and penalised.
- Rationale: it keeps the mining-null threshold (§4.3) attainable for realistic edges. Re-calibrate the budget after batch 1 from the null distribution actually observed.

**Card contents (frozen by hash before any run):**
- id and version;
- mechanism, and who is on the other side;
- exact entry, exit, stop and target rules;
- timeframe and session;
- parameter grid;
- expected trades per month;
- baseline and ablation definitions;
- primary metric;
- kill criteria;
- data window;
- author (human or AI);
- date.

### 4.2 Screening (G2)

- **Engine.** The repository's parity-proven Python event engine. It is proven at 72/72 Model-4 parity on M15 (measured, repo); M5 support is **unknown** and must be checked first.
- **Validation.** Purged, embargoed time-series cross-validation over the development window, adapting the FRESH RFG gate: 18 months, 5 folds, embargo of at least the maximum holding time plus 1 day (López de Prado, 2018, external).
  - A last fold, Jul–Aug 2026, is evaluated **once per batch after selection**, as an internal confirmation.
  - It is labelled *least-touched*, never *untouched*: FRESH discovery and the Gold Ratchet audit both used it.
- **Parameter choice.** Take the centre of the largest stable plateau of the parameter surface, never the maximum.
- **Primary metric.** Net expectancy per trade in $ at 0.01 lot (equivalently in R), after the frozen cost model, with a **day-block bootstrap** 95% CI. Trades within a day are correlated, and Gold Ratchet's top 5 days produced 42–56% of its profit (measured, repo).
- **Secondary metrics.**
  - Trade count, win rate, average win and loss.
  - Max drawdown in $ and % of $500, and time under water.
  - Long and short sides separately; per-session and per-month results.
  - Top-5-day profit share, and cost as a share of gross profit.

### 4.3 Multiple-testing control (the core defence)

Three layers. A candidate must pass all of them.

1. **Count everything.** Every grid point, abandoned idea and post-bug-fix rerun is a row in the registry. The trial count is an input to the statistics, not a footnote.
2. **Mining null.**
   - Re-run the *identical* search-and-select procedure on null data: time-shifted or randomised entries with the same frequency, holding-time distribution, stop/target geometry and long/short mix.
   - Do this about 200–1,000 times.
   - The real batch winner must exceed the **95th percentile of the best-of-batch null**.
   - This automatically accounts for the batch size, the grid and the selection rule. FRESH used a best-of-100 mining null for UEP_v1 (measured, repo).
3. **Holm correction** across the batch's hypotheses, on each one's primary test, as a cross-check. Report a deflated Sharpe ratio wherever a Sharpe is quoted (external: Bailey & López de Prado, 2014).

White's Reality Check, Hansen's SPA or Romano–Wolf step-down are acceptable substitutes for layer 2 (external). The mining null is preferred because it tests the whole procedure as actually run.

### 4.4 Baselines and ablation

Each candidate is compared with:

- **(a) Exposure-matched always-long.** It holds long for the same total time. This matters because of the melt-up.
- **(b) Random entry.** Same stop, target and holding rules.
- **(c) The family's simplest version.**
- **(d) Ablation.** The hypothesis with its novel component removed.

A candidate that fails to beat its ablation is rejected. MSTE module B was positive but lost to its no-pullback baseline, which made it trend beta (measured, repo).

### 4.5 Robustness battery (G3)

| Test | What it detects |
|---|---|
| Cost stress: 1.5× and 2× spread; slippage drawn from the empirical live distribution; break-even cost | Edges that exist only at idealised fills |
| Parameter neighbourhood (±1 grid step) | Knife-edge optima |
| Per-month and per-quarter expectancy; top-day concentration against bootstrap | Profit from a few events |
| Regime split using the frozen FRESH buckets (volatility, 20-day return, melt-up state) plus session | Regime-only edges |
| Entry delayed one bar, or entry offset worsened | Latency fragility |
| Long side and short side separately | Trend beta disguised as edge |
| Trade-sequence Monte Carlo at fixed 0.01 on $500 | Drawdown distribution and probability of hitting a pre-set equity floor |

### 4.6 MT5 confirmation (G4)

1. Port the strategy to MQL5 under `specs/EA_COMMON_EXECUTION_SPEC.md`, then compile clean.
2. Run the tester in Model-4 on real ticks over the development window, with realistic delay.
3. Compare **trade by trade** against Python. Aggregate agreement is not accepted. Every unexplained discrepancy is P1.
4. Confirm the inputs in the tester's Init echo.

Known tooling traps (measured, repo):
- The tester ini needs `Leverage=1:N`.
- `ToDate` is exclusive at 00:00.
- About 5% of minutes are generated even when the report says "100% quality", so check the journal for discarded real ticks.

### 4.7 Freeze and forward (G5–G6)

**Freeze.** Write a freeze record: EX5 and source hashes, parameters, cost model, and expectation bands.

**Expectation bands.** Compute them as UEP_v1's were: bootstrap the development trade list into windows of the forward length, and take p10–p90 for trade count, win rate, drawdown and the frequency of a positive sign.

**Forward run.** A record-only shadow EA (the `UEP_v1_shadow` pattern) logs signals with live bid/ask. A demo account trades the frozen EX5.

**Duration.** The forward period ends when the pre-registered trade count is reached and it has spanned at least one full month including scheduled US releases (starting policy). It does not end on a calendar date.

---

## 5. Track B: observing a compiled EA (Gold Ratchet)

### 5.1 What is already known (measured, repo; tester only, not live)

From `Desktop\GoldRatchetViabilityTest\` (MoonDog v3.38; black-box, no decompiling, by the owner's choice).

**Entries and exits**
- Stop orders only, about $1–2 inside 2–4-day highs or lows, or the 4-hour range.
- $2 broker-side stop loss from the order price; $14–15 take-profit.
- A 50% profit-lock trail.
- Five modules on magics 33301–33305; order expiries of 15–60 hours.

**Exposure**
- Clustered entries, up to 7 open positions at once.
- Median holding time 17–31 seconds.

**Tester results, $500 at fixed 0.01**

| Period | Net | Trades | PF |
|---|---|---|---|
| Jan–Jun 2026 | +$849 | 507 | 3.31 |
| Jul–Oct 2026 | +$394 | 381 | 2.58 |
| 14–31 Oct tail | — | — | 1.44 (weaker) |

**Open issues**
- The news filter is unverifiable in the tester.
- Profit-lock closes are virtual, so they need the terminal running.
- Binary integrity is unverified: it is a redistributed, encrypted commercial EA.

The parameter evaluation (in-sample) concluded "keep defaults". About 25–35% of each module's orders do not fit the inferred level rule.

### 5.2 Objectives, in priority order

1. **Execution truth.** Does live or demo execution match the tester? The tester models fill timing and spread, but not broker-side fill delay on pending stops, which is where this EA's risk sits.
2. **Performance consistency.** Is forward behaviour inside bands derived from the tester trade list?
3. **Shared asset.** Produce broker-specific stop-order slippage distributions for Track A's cost model. The broker, instrument and order type are all the same.
4. **Behavioural description.** Where does the EA earn and lose, and what conditions precede its orders? This is description, never proof of rules.

**Explicit non-goal:** recovering the exact algorithm. Trade logs show what it did, not why. About a third of orders already resist the best-fit level hypothesis, and exact-cent matching was at chance level (measured, repo).

### 5.3 Pre-registration (before the demo starts)

- **Expectation bands.** From the existing continuous Jan–Oct 2026 tester trade list, day-block bootstrap windows of 50, 100, 150 and 200 trades. Take p5/p10/p90/p95 for:
  - expectancy per trade;
  - win rate;
  - average loss;
  - share of losses above $2.50;
  - stop-modification failure rate;
  - maximum concurrent positions;
  - drawdown.
- **Stop thresholds.** The viability report's provisional stops (average loss above $3.00, PF below 1.3 after 150 trades, demo equity drawdown above 10%) are reasonable placeholders. Re-derive them from these bands so that each threshold has a known false-alarm rate.
- **Sample size.**
  - Tester expectancy is about $1.0–1.7 per trade (measured: 394/381 and 849/507).
  - Per-trade σ is about $3–4. This is an inference from the reported win/loss sizes and the $15 runners; compute it exactly from the trade list.
  - On that basis, 150–200 trades give a standard error of about $0.25–0.35. That separates "tester-like" from "no edge", but not finer distinctions.
  - At about 4 trades a day, this is roughly 2 months.

### 5.4 Data collection

| Stream | Method | Why |
|---|---|---|
| Deals, orders (incl. cancelled and expired), positions | Daily read-only export: Python MT5 API on the demo account, or terminal report | Ground-truth trade record |
| **Independent observer EA** (new, record-only, separate chart on the same account, never sends orders) | `OnTradeTransaction` ledger of every placement, modification, rejection, deletion and fill, with millisecond timestamps and bid/ask/spread at each event; periodic spread and tick-rate samples; connection-state log | Captures what history omits: the quote at placement, modification failures, spread at fill, terminal outages |
| Ticks around each trade (±30 min) | Pulled from the broker afterwards | MAE/MFE, slippage relative to the prevailing quote |
| Terminal Experts and Journal logs | Archived daily | Module attribution, EA-side messages, restarts |
| Scheduled-release calendar | Static CSV of CPI, NFP, FOMC and similar, in UTC, mapped through the clock model | News-proximity tagging |

### 5.5 Analyses

1. **Execution.**
   - Slippage by order type (stop entry, broker SL, TP, virtual close), session, news proximity and spread percentile.
   - Modification failure rate and latency.
   - Excess loss beyond the $2 stop.
2. **Tester twin.**
   - Run the same binary and inputs in Model-4 over the demo dates once ticks are served, then match trade by trade.
   - Classify each mismatch: feed, timing, fill, EA state (restart or disconnect), or unknown.
   - This is the most informative test available without source code.
   - It evaluates a fixed binary, so it involves no selection. It still touches post-2026-09-01 data, so the owner should confirm it falls outside D-02's scope (doc 03, Q2), and it must never feed Track A selection.
3. **Behaviour.**
   - Per-module statistics.
   - Entry-context features (distance to N-day extreme, ATR, session, spread, prior return) compared with matched non-entry times.
   - A simple descriptive classifier validated on held-out months, with its accuracy reported.
   - All rule statements are labelled INFERRED.
4. **Exposure.**
   - Concurrent positions, same-direction cluster losses and margin level.
   - Worst plausible cluster: 7 positions at the observed slippage tail.
5. **Regime.** Performance by the frozen FRESH buckets and by session, live against the tester.

### 5.6 Decision after the demo

- **Consistent on execution and performance:** micro-live at 0.01, framed as an execution experiment (§8).
- **Execution gap:** classify it, then re-estimate expectancy with live costs before any live run.
- **Outside bands on performance:** stop. Do not retune inputs; the earlier parameter evaluation was in-sample.

**Demo is not live.** Demo fills may be kinder than live fills; this is unknown for Vantage. A demo can falsify the execution model but cannot confirm it.

**Safety.**
- Dedicated account.
- DLL imports and WebRequest off.
- VPS uptime, because profit-lock closes are virtual.
- Watch for licence or expiry behaviour in redistributed binaries. An earlier audit found a third-party EA that self-removes on a date (measured, repo memory).

---

## 6. Convergence: separate pipelines, shared measurements

The tracks stay **separate in decision-making** and **share infrastructure and measurements**:

| Flow | Use |
|---|---|
| B → A | Live stop-order slippage and spread-at-fill on this broker calibrate Track A's cost model. This is the single most valuable cross-track product. |
| A → B | Track A's regime labels, baselines and statistics describe where Gold Ratchet earns. |
| A ↔ B | Correlate any Track A breakout candidate's daily P&L with Gold Ratchet's. A highly correlated candidate adds little to a combined book. |
| B → A (hypothesis) | At most one Gold Ratchet-inspired card per batch, e.g. "stop entry just inside multi-day extremes, tight stop, profit-lock exit". It is tested from scratch with its own trial count. **No cloning.** The rules are unproven, the defaults may be in-sample fits, and copying the product raises IP concerns. |

**An open research question that spans both tracks.** In this repository, session-range breakouts on M15 failed (D-16, D-06), yet Gold Ratchet's multi-day-extreme breakouts with a $2 stop and seconds-long holds look profitable in the tester.
- Explaining the difference would be real knowledge.
- Candidate explanations: level choice, stop size, holding time, exit mechanics, or a tester fill artefact.

---

## 7. Validation design

### 7.1 Data windows

| Window | Use | Status |
|---|---|---|
| 2024-10-16 → 2025-12-31 (real ticks) | Development; regime contrast | Touched by MSTE |
| 2026-01-01 → 2026-06-30 | Development, primary 2026 stratum | Heavily touched; possibly in LLM training data |
| 2026-07-01 → 2026-08-31 | Final CV fold, evaluated once per batch after selection | *Least-touched*, not untouched |
| 2026-09-01 → freeze date | Sealed (D-02). At most **one logged evaluation of already-frozen specs**, if the owner approves | Least-touched: Gold Ratchet audit and UEP monitoring looked at it descriptively |
| After freeze | Forward confirmation | **The only clean holdout** |
| Bars before 2024-10 (M15 2022→, H4 2018→, D1 2009→) | Family-level sanity only; never M5 execution claims | — |

Every data set is audited before use: gaps, duplicates, backward timestamps, zero or negative spreads, generated-minute share, and clock model. Originals are preserved, derived copies are logged, and nothing is repaired silently (D-12).

### 7.2 Limited 2026 history

- State conclusions as **regime-scoped**, as UEP_v1 was: "an edge within the 2024–26 melt-up regime".
- Report 2024-10 to 2025 and 2026 separately. A candidate that works only in 2026 is flagged, not rejected outright, and is not extrapolated.
- A periodic regime gate (the RFG quarterly gate) acts as a kill switch in forward use.

### 7.3 Trade frequency and sample size

To detect a true expectancy μ at about t = 2, the required number of trades is n ≈ (2σ/μ)². Here σ is the per-trade standard deviation in R; stop/target systems typically run 1.0–1.5 R (external rule of thumb, to be measured per candidate).

| True expectancy μ | σ = 1.0 R | σ = 1.5 R |
|---|---|---|
| 0.10 R | ~400 trades | ~900 |
| 0.20 R | ~100 | ~225 |
| 0.30 R | ~45 | ~100 |

**Implications.**
- M5 strategies with 1–3 trades a day reach a few hundred trades in a year of data, so the user's M5 preference is statistically sensible.
- Slow H4 strategies cannot be validated on 22 months of ticks.

**Policy (starting, to calibrate).** A candidate is evaluable only if its day-block bootstrap 95% CI half-width is smaller than its point expectancy.
- The binding test is the mining null, not the raw CI.
- Clustering means effective N < trade count.

### 7.4 Rejection criteria (any one rejects)

| Criterion | Starting policy | Rationale | Calibration |
|---|---|---|---|
| Mining null | Batch winner ≤ 95th pct of best-of-null | Controls whole-procedure selection | Null size and percentile fixed per batch in the registry |
| Ablation | Fails to beat the version without its novel component | The idea must add something | — |
| Cost | Expectancy sign flips at 1.5× measured round-trip cost, or break-even cost < 2× measured | Live slippage tails exceed tester costs | Replace 1.5×/2× with live-measured slippage quantiles from Track B |
| Parameter | Any ±1-step neighbour flips sign | Knife-edge optimum | — |
| Concentration | Profit share of top-5 days above its 95th pct under a bootstrap with the same mean | Profit from a few events | Bootstrap-derived, not a fixed % |
| Parity | Any unexplained Python↔MT5 trade-level mismatch | Python is not execution truth | — |
| Sample | CI half-width ≥ point expectancy | Insufficient evidence | §7.3 |
| Prior rejection | Equivalent to a settled rejection in `DECISIONS.md` | No re-litigation without new evidence | — |

### 7.5 Demo forward (G6)

- Pass: trade count, win rate, drawdown band and edge sign all inside the pre-registered p10–p90 bands (D-05).
- Execution metrics (spread at fill, slippage) must be within the cost model.
- No changes are made during the window. A change creates a new version and a new window.

### 7.6 Live monitoring

- **Daily (automated):**
  - Deal-level P&L reconciliation.
  - Expected positions against actual positions.
  - Terminal, VPS and connection status.
  - Comparison with the shadow EA's intents.
- **Weekly:** execution metrics against the cost model.
- **Monthly:** consistency against the bootstrap bands, plus a one-sided CUSUM on per-trade net P&L relative to the development distribution. The CUSUM threshold is set by simulation for a chosen false-alarm rate.

### 7.7 Retirement (any trigger retires that version; a change requires a new version and a new forward period)

1. **Execution:** rolling realised cost exceeds the strategy's break-even cost margin over N trades.
2. **Performance:** cumulative live net P&L falls below the 5th percentile of bootstrapped development paths of the same trade count, or the CUSUM alarms.
3. **Regime:** the periodic gate turns negative.
4. **Operational:** an unexplained discrepancy (P1) stays unresolved past a set deadline, or the broker changes its contract specification.

---

## 8. Risk management requirements

- A broker-side stop on every order. Virtual-only exits are not acceptable as the sole protection.
- Fixed 0.01 lot. Per-trade risk is the stop distance in $ and is reported as % of current equity.
- Cap concurrent positions and same-direction exposure per strategy, and account-wide.
- An account-level daily equity circuit breaker. This is a safety control against malfunction, **not** an edge improvement, and it is excluded from performance attribution.
- No grid, martingale or averaging-down. Earlier grid EAs ended in stop-outs on a $71 move (measured, repo).
- Handle weekend gaps and margin checks before each order.
- Unique magic numbers per strategy and module; one ledger schema across sim, tester, demo and live.
- Probability of hitting a pre-set equity floor is computed from trade-sequence Monte Carlo before any live run.
- **Micro-live capital is tuition for execution data.** Use only an amount the owner accepts losing in full. Scaling beyond 0.01 requires the evidence in doc 03 §6.

---

## 9. Architecture

**Principle:** reuse what exists, and add only what closes a real gap.

| Component | Tool | Status |
|---|---|---|
| Lead coordinator | Claude Code (one lead) | Exists |
| Workers (≤ 2 concurrently) | W1: Python research and statistics. W2: MQL5 port and tester runs | — |
| Independent verifier (1) | `verifier` agent, tasked to falsify: leakage, trial-count integrity, recompute key statistics from raw ledgers | Exists |
| Tick and bar data | MT5 → parquet (`output/sim_cache/`), `src/zgb_sim/tick_loader.py` | Exists |
| Holdout seal | `src/zgb_sim/holdout_guard.py` + access log | Exists |
| Research engine | FRESH Python event engine (M15 parity-proven) | Exists; **M5 support to verify** |
| Execution truth | MT5 tester Model-4 via scripted ini (MSTE `run_tester.ps1` pattern) | Exists |
| Specs | `research/eas/<ID>/{hypothesis.md, SPEC.md}` | Pattern exists; add a **card template** |
| **Experiment registry** | Append-only `research/registry/experiments.jsonl` in git. One row per trial: id, card hash, data hash, code commit, grid point, metric, decision | **New.** FRESH §7 specified one; it was never created |
| **Unified trade-ledger schema** | One CSV/parquet column set for sim, tester, demo and live | **New.** It makes reconciliation a join |
| **Statistics module** | Block bootstrap, mining null, Holm, deflated Sharpe, power, CUSUM, with known-answer tests | **New, small** |
| Track B observer EA + exporters | New record-only MQL5 (shadow-EA pattern), daily export script | **New** |
| Reporting | Markdown per batch plus one static HTML summary; no server, no database | Exists (static dashboard pattern) |

DuckDB over parquet is optional for ad hoc queries. No database server, message queue or web dashboard is justified at this scale.

### 9.1 Where AI helps, and where it must not decide

| AI adds value | Deterministic software must decide |
|---|---|
| Drafting hypothesis cards from mechanisms and literature | Data audit and cleaning |
| Writing engine, port and analysis code (then tested) | Backtest execution and cost application |
| Adversarial critique of cards, code and reports | Statistics, nulls and gate pass/fail |
| Translating specs to MQL5 | Selection from grids (plateau rule) |
| Explaining discrepancies; writing documentation | Freeze, monitoring and retirement triggers |

### 9.2 Stopping the research from becoming an optimisation loop

1. No result is viewed before its card hash is in the registry.
2. A batch has a fixed trial budget. More trials require a new batch, which raises the registered N.
3. Reruns after bug fixes are logged as trials.
4. Nobody, human or AI, edits a strategy after seeing its forward results. That makes a new version (the D-03 pattern).
5. Holdout data is read only through the guarded loader, and every read is logged.
6. Gate verdicts come from scripts comparing registry thresholds with results, not from narrative judgement.
7. **Program stop rule:** if two consecutive batches yield no G4 survivor, stop discovery and report a null result. A null result is a valid outcome (FRESH §0).

---

## 10. Phased roadmap (gates, not dates)

| Phase | Content | Exit gate |
|---|---|---|
| **P0 Setup** (no trading, no backtests) | Registry, card template, ledger schema, statistics module with tests; cost model from existing measurements; verify engine M5 support; Track B protocol, expectation bands and observer-EA spec | Verifier passes; owner approves the protocol |
| **P1 Track B demo** (longest lead time; starts first) | Run Gold Ratchet on demo with the observer EA; daily exports | Pre-registered trade count reached (≈150–200) |
| **P2 Track A batch 1** | At most 8 approved cards; Python screen; robustness; mining null | Survivors pass G3 |
| **P3 MT5 confirmation** | Port, compile, Model-4 real ticks, trade-level parity | Zero unexplained mismatches |
| **P4 Freeze + forward** | Shadow + demo for frozen survivors | Inside bands at the pre-registered count |
| **P5 Micro-live** (owner decision) | 0.01 on $500, Track B and/or Track A | Live costs within model; no retirement trigger |
| **P6 Monitor** | Daily, weekly and monthly checks; retirement rules | Ongoing |

**Sequencing.** UEP_v1's 2026-12-01 checkpoint is the first forward test of the RFG method itself. Do P0 and P1 before it. Start P2 screening after it. If the checkpoint returns METHODOLOGY_WARNING, revise the validation method before spending the trial budget.

---

## 11. Potential failure points and self-challenge

**Operational failure points**
- Terminal or VPS downtime, which disables virtual exits.
- Symbol-suffix differences between accounts (`XAUUSD` vs `XAUUSD.sc`).
- Broker clock and DST mislabelling in joins.
- The OTP login issue on the sim account for Python pulls (OI-5).
- Exclusive use of the MT5 terminal between tester runs and live monitoring.
- Silent setfile errors (D-10).

**Assumptions that could invalidate the plan**
- *The development window holds any persistent M5 edge net of retail costs.* The repository's base rate suggests it may not.
- *The tester's real-tick feed is close enough to live.* It is measured as spread-pessimistic but blind to pending-fill delay.
- *Demo execution resembles live execution.* Unknown for Vantage.
- *The 2024–26 regime persists for the forward window.* Nothing guarantees it.

**Where hidden overfitting can still enter**
- **Card authorship.** The human or AI writing cards already knows how gold behaved in 2024–26. Mechanism requirements reduce this but cannot remove it.
- **Null design.** A null that is too easy (for example, ignoring long-bias) inflates significance. The nulls must match exposure.
- **Re-batching.** Batch 2 built from batch 1's near-misses inherits selection. Its registered N must include batch 1's trials.
- **Cost model.** Calibrating costs on the same period used for selection.
- **Track B.** Studying the one EA that "looked good" is survivorship. Its insights are hypotheses only.

**Data needed but missing**
- Live fills for stop orders at 0.01 on this account type (Track B will supply them).
- Any regime other than the melt-up.
- Demo-versus-live fill comparison on Vantage.
- Real-tick history before 2024-10.

**Sources of false confidence**
- Tester PF from tight-stop scalpers.
- Bootstrap CIs that ignore regime dependence.
- A forward window that happens to share the development regime.
- Agreement between Python and MT5 when both share the same flawed data.

**Possibly unnecessary complexity**
- The CUSUM monitor duplicates the bootstrap-band checks. One of them may be enough.
- The Track B behavioural classifier is optional; execution measurement is the core.
- Holm correction duplicates the mining null and is kept only as a cheap cross-check.

The simplest alternative is compared in doc 03 §4.

---

## 12. Final recommendation

1. **Start with Track B execution measurement.** It costs no discovery budget, time is its only bottleneck, and its output (live stop-order costs on this broker) improves every later Track A decision.
2. **Run Track A as small, pre-registered, counted batches** through the existing FRESH machinery. Add three missing pieces: a registry, a common ledger schema and a statistics module. Expect most hypotheses to fail. Stop after two empty batches.
3. **Treat every 2026 historical result as in-sample** for AI-generated ideas. Only forward data after a hash-recorded freeze counts as confirmation.
4. **Use real money only as a 0.01-lot execution experiment** until live trade-level evidence, not backtests, supports more.
