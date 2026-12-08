# 01 — Video Research Audit

**Source:** "I Built an INSANE Fable 5.2 Trading Bot That Made $89,117 (Full Guide)", YouTube auto-generated English transcript (441 lines, read in full).
**Reviewed:** 2026-11-16. Independent review: no other analyses of this video were consulted.
**Evidence limit:** this audit covers only the audio transcript. Anything shown on screen but not spoken, such as tables, code, prompts, equity curves or trade lists, was not available. "Demonstrated" therefore means "narrated as having happened", not "independently observed".

**Evidence labels used throughout**

| Label | Meaning |
|---|---|
| **[A]** | Explicitly stated or demonstrated in the transcript |
| **[B]** | Claimed by the creator without sufficient supporting evidence |
| **[C]** | Reasonable inference by this reviewer |
| **[D]** | Cannot be verified from the transcript |

---

## 1. Transcription errors (none change the technical content)

| Transcript | Probable intended wording |
|---|---|
| "Fable 13 actually only took 13 minutes" | "Fable actually only took 13 minutes" |
| "a whole moving average slope strategy" | "a **Hull** moving average slope strategy" |
| "Strategies that occur fitted to the in-sample data will fail" | "Strategies that are overfitted…" |
| "sharp ratio" | Sharpe ratio |
| "strategy 10 which one during the hidden year" | "…which **won** during the hidden year" |
| "a strategy which edge" | "a strategy with edge" |

---

## 2. Reconstruction of the experiment

### 2.1 Setup

- **Researchers.** Two Claude Code sessions, Fable 5.2 and Opus 5.5, received the same prompt. Each was "locked into its own folder" so neither could read the other's data [A]. How the lock was enforced is not stated [D].
- **Data.** BTCUSDT 4-hour candles from Bybit, downloaded by Claude, which was also asked to "fact-check the information" [A]. Whether the data is spot or perpetual is not stated, and neither are the fact-check results [D].
- **Split.**
  - In-sample (IS): April 2020 to October 2025, **12,240 candles** [A].
  - Hidden out-of-sample (OOS): **2,191 candles** [A].
  - 2,191 four-hour candles is exactly 365.2 days of a 24/7 market, so the hidden year is about **Nov 2025 to Oct 2026**, ending roughly two weeks before this review [C].
- **Hiding the data.** Claude was asked to "hide the exam so all of the candles are hidden" [A]. Whether the hidden data was physically absent from the research folders, or only withheld by instruction, is not stated [D].
- **Engine.** Claude also generated the backtester and the strategy template "to make this a fair test" [A]. Fees and slippage were "factored in" [A], but their values are never given [D]. Funding costs, which matter if the data is perpetual futures, are not mentioned [D].

### 2.2 The research prompt (as paraphrased in the video) [A]

- "You are a quant researcher; find strategies for BTC on the 4-hour timeframe."
- Create **100 distinct rule-based strategies** each, spread across families: trend following, mean reversion, breakout momentum, volatility, regime filters, and combinations.
- Use only data up to the current bar (no look-ahead).
- All 100 will be scored on the hidden period. "Optimize for robustness, not for the best in-sample number."
- Deliver: the top five ranked, why each should hold up OOS, one champion, its biggest risk, and the ideas tried and abandoned, with reasons.

The full prompt text is not shown [D].

### 2.3 Model behaviour [A, results not shown]

- **Run time.** Fable finished in about 13 minutes, Opus in about 17.
- **Opus** found that slower horizons helped about 80% of its strategies, then applied a single global horizon rule to all of them.
- **Fable** stress-tested every year separately, parameter settings, higher fees and late entries, and listed caveats. None of these stress-test results are shown [D].

### 2.4 In-sample results reported

| Item | Value | Label |
|---|---|---|
| Fable champion **S100**: breakout taken only when 2 of 3 slow trend signals agree | +791%, $10k → about $89k | [A] |
| Max drawdown attributed to Fable's pick | 49.28% | [A]; attribution to S100 is [C] |
| Fable #2 | +896%, Sharpe 1.13, max DD 41% | [A] |
| Opus champion **S84**: breakouts in the direction of the 6-month trend | +331%, max DD 60.67% | [A] |
| Best IS Sharpe of all 200 strategies: Fable **S14**, 50-day moving average | Sharpe 1.44, $10k → $181k | [A] |
| BTC buy-and-hold, IS | +1,600%, max DD 77%, Sharpe 1.16 | [A]; consistent with public BTC history [C] |
| Strategies that beat buy-and-hold IS | Fable 2 of 100, Opus 0 of 100 | [A] |
| Biggest risk named by both champions | Sideways, whipsawing markets | [A] |

The video title's "$89,117" is S100's **in-sample backtest** equity on $10,000 (+791% gives $89,100) [C, high confidence]. It is neither realized profit nor an OOS result.

Fable #2 shows a higher return and a lower drawdown than the champion S100. Why S100 was preferred is not explained; the creator only says one could ask Fable [A].

### 2.5 The hidden-year audit

- **The referee.** "The session" was made referee: unlock the hidden year, run all 200 strategies, review the engine and tests, "prove nobody cheated" and report [A]. Whether the referee was a separate session or model is ambiguous [D].
- **Market context.** BTC fell **29.44%** over the hidden year [A]. This is not verified here [D].
- **The best IS strategy.** S14 "ended up flopping": it made +3.12% in the hidden year. This is the most natural reading of lines 187–206 [C].
- **The best hidden-year strategy.** Opus **S10** (Hull MA slope) made **+83%** in the hidden year after **−67%** IS [A].
- **Highest hidden-year Sharpe.** Opus **S61** scored 2.42 on **four trades**. The creator rightly flags this as suspicious [A].
- **Overall.** "Almost every single strategy" from both models beat BTC's −29% [A]. No distribution is shown [D].
- **Missing.** The hidden-year results of the two pre-committed champions, S100 and S84, are never clearly stated [D].
  - Line 289 ("the top pick from Fable which actually outperformed Opus") is ambiguous about the period.
  - This is the single number that actually tests the methodology, and it is missing.

### 2.6 Deployment demonstration [A]

1. Claude generates a Pine Script version of a strategy. It is loaded into TradingView and backtested visually.
2. The creator suggests iterating with Fable to "refine the strategy, make it better… see what's more profitable".
3. A Bybit webhook is set up. A TradingView alert sends a signal, and Bybit places the order. This can run on a Bybit demo account or on a small real sub-account.
4. For the demonstration the creator picks **S10**, the hidden-year winner, "just for the purpose of this".

### 2.7 Pre-live advice [A]

- Forward-test for "a few months" on demo or small capital, then scale up gradually.
- Even a one-year OOS test can be outdated by a regime change.
- The video carries exchange affiliate links and a paid community. This is a disclosed commercial interest [A].

---

## 3. Technical strengths

1. **The holdout was declared before generation**, and all 200 strategies were scored on it, not only the champions.
2. **The prompt penalised in-sample optimisation.** It asked for robustness over IS-best and for a log of abandoned ideas, which makes the real search width visible.
3. **Costs were included**, although at unknown levels.
4. **The design is a crude replication.** Two independent generators worked from the same prompt with separated workspaces.
5. **Standard robustness checks** (per-year, higher fees, late entries) were run by at least one model.
6. **Correct scepticism.** The creator distrusts a Sharpe above 2 and low trade counts, and treats drawdown as a sizing constraint.
7. **Sensible deployment staging.** Demo or small capital first, gradual scale-up, and awareness of regime change.

---

## 4. Weaknesses, bias and statistical issues

### 4.1 Summary map against the 15 audit dimensions

| # | Dimension | Main issue (section) | Severity |
|---|---|---|---|
| 1 | Data integrity | Spot/perp unknown; validation unshown (4.9) | Low–Med |
| 2 | Look-ahead / leakage | **Model weights already contain the hidden year** (4.2) | **High** |
| 3 | Data snooping | 200+ trials, no correction (4.4) | **High** |
| 4 | Overfitting | Selection rule undefined; global horizon fitted IS (4.7) | Med |
| 5 | IS/OOS design | Single split, single year, single asset (4.6) | High |
| 6 | Holdout independence | Holdout reused for selection and refinement (4.3) | **High** |
| 7 | Selection / ranking | Discretionary narrative ranking (4.4) | High |
| 8 | Sharpe reliability | 1-year Sharpe SE ≈ 1.0; trade counts unreported (4.6) | High |
| 9 | Drawdown / risk-adjusted | Benchmark confound (4.5) | Med |
| 10 | Costs / execution | Values unknown; Pine port parity unverified (4.8) | Med |
| 11 | Regime dependency | Both champions fear chop; one OOS regime (4.5, 4.6) | Med |
| 12 | Significance / robustness | No significance tests or nulls (4.4) | High |
| 13 | Reproducibility | No code, data hashes, full prompts or seeds (4.10) | High |
| 14 | Forward testing | Advice sound; no pass/fail criteria (4.11) | Med |
| 15 | Live operational risk | Webhook chain with no described safeguards (4.11) | Med |

### 4.2 Leakage through the model itself (the issue the video does not consider)

- **Problem.** Hiding candles from the file system does not hide history from a language model. The hidden year runs to about October 2026. Models of this generation are trained on data that reaches well into 2026; this reviewer, from the same model family, has a June 2026 knowledge cutoff. Both models were also told the hidden period starts "after October".
  - A model that "knows" BTC trended down or chopped during that period can lean towards slow, regime-filtered or short-capable designs without ever reading a hidden candle.
- **Evidence in transcript.** None either way. The issue is never raised [C].
- **Why it matters.** It breaks the premise that the OOS test is a test of the models' research ability. Any hidden-year "skill" is confounded with memorisation.
- **How to investigate.**
  - Probe each model's knowledge of BTC from Nov 2025 to Oct 2026 before the run.
  - Repeat the experiment with a model whose training cutoff precedes the holdout.
  - Score only on data after both the strategy freeze and the model's training cutoff.
- **Better design.** For LLM-generated strategies, the only clean holdout is a true forward period.

### 4.3 The holdout stopped being a holdout

- **Problem.** After unlocking, every strategy was scored on the hidden year. The strategy used to demonstrate live deployment (S10) was then chosen *because* it won that year, and the creator recommends refining the Pine script with Fable "to make it more profitable".
  - From that point, no data remains that has not influenced selection.
  - S10 lost 67% over a +1,600% bull market and gained 83% in a −29% year. That profile fits short or contrarian exposure in one regime far better than it fits a durable edge [C].
- **Further unknowns.**
  - The same agent that hid the data could access it [D].
  - The referee's independence is unknown [D].
  - An LLM reviewing LLM-written code shares its failure modes, so it is not independent verification [C].
- **Better design.**
  - Keep holdout data off disk until the specifications are frozen and hashed.
  - Evaluate with a fixed script.
  - Use the holdout once, for pre-committed picks only.
  - Treat any post-holdout change as a new version that needs new forward data.

### 4.4 Multiple testing and discretionary selection

- **Problem.** At least 200 strategies were tested. The hidden variants add more: abandoned ideas, Opus's horizon search applied across all 100, and Fable's stress-test settings.
  - No correction for multiplicity is mentioned.
  - The champion was chosen by LLM narrative ("why it trusts each"), not by a pre-specified rule.
- **Magnitude (approximate, illustrative) [C].** Assumptions: i.i.d. returns, zero true edge, independent strategies.
  - The standard error of an annualised Sharpe estimated over T years is about 1/√T (Lo, 2002, external). Over 5.5 IS years that is about **0.43**.
  - The expected maximum of 200 independent standard normal draws is about 2.75. So the expected **best** IS Sharpe from 200 zero-edge strategies is about 2.75 × 0.43 ≈ **1.2**.
  - Correlated strategies reduce the effective N and the threshold: N_eff = 20 gives about 0.8.
  - The best observed IS Sharpe was **1.44**. Buy-and-hold, with no search at all, scored **1.16**.
  - The search's best result is therefore not clearly separable from luck plus market beta.
- **How to investigate.**
  - Count every trial.
  - Compute a deflated Sharpe ratio (Bailey & López de Prado, 2014, external).
  - Re-run the entire generation-and-selection procedure on null data (randomised entries with matched exposure) and see where the real champion falls in the distribution of null champions.
- **Better design.**
  - Pre-specify the selection rule.
  - Cap and record the trial budget.
  - Require the winner to beat the best-of-N null, not zero.

### 4.5 Benchmark and exposure confound

- **Problem.** IS was dominated by a +1,600% rally, so long-biased rules look good. Even so, only 2 of 200 beat buy-and-hold.
  - In a −29% year, any strategy that is sometimes flat or short beats buy-and-hold by construction. "Almost every strategy beat BTC" mostly measures **exposure**, not skill [C].
  - Lower drawdown than buy-and-hold has the same cause.
- **Better design.** Compare each strategy with exposure-matched random-entry baselines, report the long and short sides separately, and measure risk-adjusted excess over those baselines.

### 4.6 Sample size, Sharpe reliability and the single split

- **Problem.**
  - With one asset, one IS/OOS split and one OOS year, a hidden-year Sharpe has a standard error of about **1.0** [C].
  - Ranking 200 strategies on that is close to ranking noise.
  - Slow 4-hour rules likely trade rarely: S61 made four trades in the year [A]. The champions' trade counts are never reported [D].
- **The rank reversal.** "The best backtest flopped and a loser won" is the most informative observation in the video. It is consistent with IS rank carrying little information about OOS rank, but one year cannot separate that from a simple regime change.
- **Missing statistics.**
  - Rank correlation between IS and OOS across all 200.
  - Fraction of strategies positive OOS.
  - OOS distribution against a null.
  - Trade counts.
- **Better design.**
  - Use multiple OOS windows (walk-forward or purged cross-validation) and possibly multiple instruments.
  - Report the IS→OOS rank correlation as the headline test of whether the selection process works.

### 4.7 Overfitting and parameter choice

- **Problem.**
  - How parameters were chosen is not described [D].
  - "Robustness" was requested but not defined.
  - Opus fitted one horizon on IS data and imposed it on all 100 strategies. That is one more fitted parameter, and it makes the 100 strategies more correlated [C].
- **Better design.** Pre-declare coarse parameter grids, choose from the centre of stable plateaus rather than the peak, and report neighbour stability.

### 4.8 Costs and execution realism

- **Problem.**
  - Fee and slippage values are unknown [D], and perpetual funding is not mentioned [D].
  - At 4-hour frequency with few trades, BTC costs are probably second-order [C]. That will not hold for our M5 gold work (see document 02).
  - The Pine Script port was never shown to reproduce the Python engine's trades [D]. Pine's fill conventions (next-bar-open fills, intrabar assumptions, possible repainting through higher-timeframe requests) can differ silently.
- **Better design.** Use measured cost distributions, show trade-level parity between the research engine and the execution platform, and stress costs until the break-even point is known.

### 4.9 Data integrity

- **Problem.** The data was downloaded and "fact-checked" by the same agent, and no results were shown [D]. TradingView's feed may differ from the Bybit download [C].
- **Risk.** Probably low for BTC 4-hour data, but unverified.
- **Better design.** Data audit report (gaps, duplicates, timestamps, outliers), file hashes, and a second-source cross-check.

### 4.10 Reproducibility

- **Problem.**
  - No code, data hashes, full prompt, model settings or seeds are provided.
  - LLM generation is non-deterministic: a rerun would produce 200 different strategies.
  - "Fable vs Opus" rests on **one run per model**, so it supports no conclusion about which model researches better [C].
- **Better design.** Version every specification and its data, log model identifiers, and run each generator several times before comparing them.

### 4.11 Forward testing and live operations

- **Problem.**
  - The forward-test advice is sound, but it has no pre-specified pass/fail criteria or duration.
  - The TradingView → webhook → Bybit chain adds failure modes with no stated controls: missed or duplicate alerts, position desynchronisation, exchange or API outages, API-key permissions, and leverage or liquidation risk if perpetuals are used.
  - No kill switch or monitoring is described [D].
- **Better design.**
  - Pre-registered forward criteria.
  - Reconciliation of the expected and actual position after every signal.
  - Exchange-side stops.
  - Alerting.
  - A hard account-level loss stop.

### 4.12 Claims that outrun the evidence [B]

- **"Made $89,117"** (title). This is an in-sample backtest of S100, not money made.
- **"To avoid over fitting bias… keep this test as unbiased as possible".** The test is only partly protected (4.2–4.4).
- **"TradingView's data is very accurate".** Asserted, not shown.
- **"Fable… stress tested everything"** and **"Fable… outperformed Opus".** No numbers are shown for either.
- **"Now essentially you have a working trading bot".** It works mechanically; whether it has an edge is unestablished.

---

## 5. Lessons worth retaining

1. **Declare the holdout before generation, score everything once, and publish the full distribution**, not just the winners.
2. **Make the search width visible.** Logging abandoned ideas is a cheap, useful form of trial counting.
3. **Ask the generator for robustness, but enforce it with rules.** An LLM's narrative about why a strategy is robust is not evidence.
4. **Rank reversal is the expected outcome** when many similar strategies are ranked on one sample. Selection procedures must be validated, not just strategies.
5. **AI makes strategy generation almost free, so multiplicity becomes the main risk.** Rigor has to scale with the number of trials.
6. **For LLM researchers, historical holdouts that predate the model's training cutoff are contaminated.** Forward data is the only clean test.
7. **Beat an exposure-matched baseline**, not buy-and-hold, in a trending or crashing market.
8. **Forward-test small before scaling**, with criteria written down before the test starts.
