# 06 - MT5 Strategy Tester and quantitative-testing methodology

Retrieved 2026-11-01. IMPORTANT ACCESS CAVEAT: every direct fetch of metatrader5.com and mql5.com failed (connection refused, host 203.29.60.247) from this environment. Facts marked [SNIPPET] come from web-search result summaries of those pages; facts marked [KNOWLEDGE] are from the author's background knowledge of MetaQuotes docs and the literature and were NOT re-verified today; each must be confirmed against the official page before it drives a decision. Nothing here was verified by running the tester.

## 1. Tester modes and fidelity

Modes (names as in the tester UI) [SNIPPET S1, KNOWLEDGE]:
- Every tick based on real ticks: replays the broker's stored tick history. Slowest, highest fidelity; recommended for scalping/arbitrage (S2 snippet).
- Every tick (generated): ticks synthesised from M1 bars. Spread is not modelled but read from history.
- 1 minute OHLC: only the four OHLC prices of each M1 bar are used as ticks; "no intermediate ticks are generated, and the specified price can differ strongly from the market price at execution" (S3 snippet, German help paraphrase). Pending/SL/TP orders can fill at stated prices in this mode (S3 snippet) - optimistic for stop-based exits.
- Open prices only: one price per bar; fine only for EAs that act on bar open.

Fidelity limit for our use: a scalper with pip-scale TP/SL and cost sensitivity (see doc 03) must be judged on real ticks. M1-OHLC and open-price modes cannot show intra-minute path order (TP before SL or vice versa) and give a single spread per bar.

## 2. Real ticks: acquisition and fallback

- Real tick history is downloaded by the terminal from the broker's trade server on demand (and cached per symbol) [KNOWLEDGE]. Coverage depth is broker-dependent.
- Fallback: the MQL5 book states that if a minute bar exists in the symbol history but has no ticks for that minute, the tester generates ticks for that minute (S2 snippet). A 2026 MQL5 article reports a run in "Every tick based on real ticks" showing 0% real ticks, with a journal note that real ticks began later than the test period and generation was used; a later period showed 100% (S4 snippet; specific build, Oct 2026). So: YES, silent-ish mixed fallback happens; the tester report's "history quality" / real-tick percentage and the journal are the only guards.
- Exact journal wording was NOT obtained. Procedure: after every run, search the Journal for lines about real ticks/generation, record the real-tick percentage, and reject runs below an agreed threshold (e.g., 99%) for any claim.

## 3. Spread handling

- Every-tick generated and 1-minute OHLC: the tester does not model spread; it reads the spread stored in the bar history, and falls back to the last known spread if the historical value is zero or negative (S5 snippet). Forum observations that one value per minute applies (apparently the highest in the minute) are user reports, not official (S5).
- Help states the spread is always treated as variable in the tester [S6 snippet, German page "testing features"], i.e., not the "current spread" fixed at test start. [KNOWLEDGE: MT4's fixed/current-spread option does not exist in MT5.]
- Real ticks: bid/ask from the real tick stream, so spread varies tick by tick. This is the only mode where rollover spread widening is represented faithfully (if the broker's tick history records it).
- Consequence for 1-minute OHLC mode: spread inside a bar is a single historical number, so intra-bar spread spikes are blurred and the SL/TP order of touching is unknowable. Cost-sensitive scalpers are overstated.
- Custom symbols: spreads/ticks are whatever the user imports; fidelity is the user's data [KNOWLEDGE].

## 4. Execution delay, slippage, commission

- Delay: official help says a delay is inserted between sending a trade request and execution; pending orders get the delay at placement only. "No delay" executes at requested prices (ideal conditions); "Random delay" aims to approximate reality (S7 snippet). Slippage in the tester arises from non-zero delay; forum opinion recommends random delay for stress tests (S7, user opinion). Known bugs: random delay causing invalid-stop errors and a 2021 confirmed requote bug (S7, forum).
- Delay should exceed worst plausible ping plus broker processing, per forum discussion (opinion).
- Commission: taken from the symbol/account commission setup in the tester's symbol settings; not fetched, [KNOWLEDGE]. Verify that tester deal commissions equal broker deal commissions with a one-lot test.
- Margin/leverage/contract specs come from the symbol of the connected broker; mismatch vs live account is a common error [KNOWLEDGE].

## 5. Forward testing, optimization, OnTester

- Optimizer "forward" option splits the period (1/2, 1/3, 1/4, custom date) and reports forward results separately [KNOWLEDGE]. It is a single split, not a rolling walk-forward; do our own rolling WFO outside.
- Genetic optimization reduces compute but biases toward local optima; the number of tested passes must be recorded for multiple-testing correction (section 7).
- OnTester() returns a custom criterion; custom criterion "max" is user-defined. Be careful it is not an in-sample vanity metric [KNOWLEDGE].

## 6. Pitfalls and MQL5 API notes [KNOWLEDGE unless stated]

- Look-ahead via the forming bar: reading bar index 0 (open/high/low/close/indicator buffer) mid-bar uses data that changes; decide on shift 1 or define explicitly. In "Open prices only" mode bar-0 values look final but are not in live.
- iCustom/indicator buffers: indicators that repaint, or use future bars (fractals, zigzag), leak. Check CopyBuffer shift and whether buffer values change after bar close.
- Tester vs live: the tester assumes the stop/limit fill at stated prices in OHLC modes; live has slippage and rejection.
- Always handle TRADE_RETCODE_* (e.g., REQUOTE, REJECT, PRICE_CHANGED, TRADE_CONTEXT_BUSY, NO_MONEY, INVALID_STOPS, DONE_PARTIAL, PLACED, DONE). Check the retcode in MqlTradeResult plus the deal result via OnTradeTransaction (TRADE_TRANSACTION_DEAL_ADD) rather than assuming OrderSend success equals fill.
- OrderCalcMargin(action, symbol, volume, price, margin) computes required margin for a hypothetical order; use it before sizing, but results depend on ACCOUNT_MARGIN_MODE and symbol margin settings.
- SymbolInfoDouble/SymbolInfoInteger(SYMBOL_TRADE_STOPS_LEVEL, SYMBOL_TRADE_FREEZE_LEVEL, SYMBOL_VOLUME_STEP/MIN/MAX, SYMBOL_TRADE_TICK_VALUE, SYMBOL_SPREAD) must be read at runtime; do not hardcode.
- Time: TimeCurrent() is server time, TimeGMT() is derived from the PC clock (in tester, simulated); DST differences between server time and UTC require an explicit table. [KNOWLEDGE]

## 7. Hedging vs netting

Account type is ACCOUNT_MARGIN_MODE: ACCOUNT_MARGIN_MODE_RETAIL_NETTING, _EXCHANGE, _RETAIL_HEDGING [KNOWLEDGE].
- Hedging: each entry is its own position (ticket); long and short can coexist on the same symbol; a position can be closed or modified independently by ticket. Position magic identifies the strategy; PositionSelect by ticket/ index and filter on POSITION_MAGIC.
- Netting (and exchange): one net position per symbol; a new opposing trade reduces, closes or flips it; position-level SL/TP is shared. Position magic is that of the last-modifying deal in practice - magic does not partition exposure.
- Multi-strategy implications on netting: strategy B's sell closes or reduces strategy A's long; A's SL/TP is overwritten by whichever strategy last modified the position; per-strategy P&L must be reconstructed from deals (DEAL_MAGIC), not positions. Mitigation: one symbol per strategy, a central order-router/ledger that nets internally, or deploy strategies on separate accounts. On hedging, strategies are isolated by magic but margin/exposure still aggregate (hedged margin treatment is broker-defined).
- Always branch code on ACCOUNT_MARGIN_MODE at init and refuse unsupported modes.

## 8. Established quantitative-testing practice [KNOWLEDGE, not re-fetched]

- Walk-forward analysis: Pardo, R. (2008), The Evaluation and Optimization of Trading Strategies, 2nd ed., Wiley. Optimize on in-sample window, trade out-of-sample, roll; walk-forward efficiency compares OOS to IS. Limits: the OOS segments are reused if the procedure itself is tuned.
- White's Reality Check: White, H. (2000), "A Reality Check for Data Snooping", Econometrica 68(5). Bootstrap test of whether the best of many rules beats a benchmark. Hansen's SPA: Hansen, P.R. (2005), "A Test for Superior Predictive Ability", J. Business & Economic Statistics 23(4); less sensitive to poor irrelevant alternatives.
- Harvey, C.R., Liu, Y., Zhu, H. (2016), "... and the Cross-Section of Expected Returns", Review of Financial Studies 29(1): with hundreds of factors tested, a new factor should clear t > 3.0, not 2.0.
- Bailey, D.H. & López de Prado, M. (2014), "The Deflated Sharpe Ratio", J. Portfolio Management 40(5): adjusts Sharpe for number of trials, non-normality and sample length. Bailey, Borwein, López de Prado, Zhu (2017), "The Probability of Backtest Overfitting", J. Computational Finance 20(4) (CSCV method). Also Bailey et al. (2014), "Pseudo-mathematics and financial charlatanism", Notices of the AMS 61(5). Practice: log every variant/pass tried and deflate.
- Monte Carlo trade-sequence resampling (shuffle or bootstrap trades): CAN show sensitivity of drawdown and ruin probability to ordering, and a CI for terminal equity under the assumption trades are i.i.d. CANNOT: validate that the edge exists, detect regime change, fix selection bias, nor represent autocorrelated or volatility-clustered outcomes (block bootstrap helps partially), nor show tail events outside the sample. A sample of trades with a rare large loss absent will under-estimate tail risk badly (relevant to high-WR/small-TP strategies).
- Sample size: binomial 95% CI. 100 trades at observed 55% WR: SE = sqrt(0.55*0.45/100) = 0.0497; Wald = 55% +/- 9.7% = 45.2% to 64.8%; Wilson = 45.2% to 64.4%. The interval includes 50%, so no WR edge is established. For a high-WR scalper: 100 trades at 90% gives ~83.7% to 94.4% (Wilson), straddling a 5/30/1.5 breakeven of 90.0% (see doc 03); even 300 trades leave the interval about +/-3.4 points. PF claims need sample of losses, not wins: with 10 losing trades, PF CI is enormous. Always report n, CI, and PF bootstrap interval.

## 9. Claim register

| # | Claim | Source URL | Retrieved (2026-11-01) | Product version | Type | Confidence | Unknown | How to test |
|---|---|---|---|---|---|---|---|---|
| 1 | Four tick models exist; real ticks best for scalping | https://www.mql5.com/de/book/automation/tester/tester_ticks (via search snippet) | snippet only; fetch refused | MT5 current | vendor docs (MetaQuotes), second-hand | M | exact wording | Open page in browser |
| 2 | Missing-tick minutes get generated ticks | same | snippet only | current | vendor docs, second-hand | M | exact journal text | Run a test on a period with a known tick gap, save Journal |
| 3 | 0% real ticks with journal fallback note in 2026 build | https://www.mql5.com/en/articles/24562 | snippet only | build Oct 2026 | independently observed (article), second-hand | M | wording | Reproduce on own broker |
| 4 | Spread read from history; last known if <=0 | https://www.metatrader5.com/de/terminal/help/algotrading/testing_features (snippet) | snippet only | current | vendor docs, second-hand | M | per-mode detail | Compare tester spread to M1 history spread in a test EA logging SYMBOL_SPREAD |
| 5 | Spread variable in tester; 1 value/minute in OHLC modes | forum: https://www.mql5.com/en/forum/15373 | snippet only | n/a | user observation | L | "highest in minute" | Log spread per tick in each mode |
| 6 | OHLC mode: no intermediate ticks; stops fill at stated price | testing_features (snippet) | snippet only | current | vendor docs, second-hand | M | | Place sl/tp inside same bar, inspect fills |
| 7 | Delay modes no/random; slippage only from delay | https://metatrader5.com/en/terminal/help/algotrading/testing ; https://www.mql5.com/en/forum/430831 | snippet only | current | vendor docs + forum opinion | M/L | | Test with 0 vs 100 ms vs random; compare fills |
| 8 | Random-delay bugs reported | https://www.mql5.com/en/forum (snippet) | snippet only | 2021 | user report | L | fixed? | Re-test current build |
| 9 | Hedging vs netting semantics | https://www.mql5.com/en/docs/constants/environment_state/accountinformation | NOT fetched (refused) | n/a | knowledge | M-H | broker specifics | Read ACCOUNT_MARGIN_MODE; test opposing orders on demo |
| 10 | Pardo, White 2000, Hansen 2005, HLZ 2016, Bailey/LdP 2014, 2017 | citations only | n/a | n/a | knowledge | H (existence), M (details) | | Verify DOIs |
| 11 | Binomial CI example | computed here | n/a | n/a | arithmetic | H | | Recompute (Wilson) |
| 12 | Commission, forward option, OnTester details | not fetched | n/a | n/a | knowledge | L-M | | Read official pages |

Source list: S1 https://www.metatrader5.com/en/terminal/help/algotrading/testing ; S2 https://www.mql5.com/de/book/automation/tester/tester_ticks ; S3/S6 https://www.metatrader5.com/de/terminal/help/algotrading/testing_features ; S4 https://www.mql5.com/en/articles/24562 ; S5 https://www.mql5.com/en/forum/15373 ; S7 https://metatrader5.com/en/terminal/help/algotrading/testing and https://www.mql5.com/en/forum/430831 .

## Access log

| Target | Result |
|---|---|
| metatrader5.com (testing, tick_generation) and metatrader5.com without www | connection refused (203.29.60.247:443), all attempts |
| mql5.com book, article 24562, docs accountinformation | connection refused |
| Web search summaries | worked; the source of all [SNIPPET] items |
| Not attempted/unavailable: real_ticks, optimization, forward, delays sub-pages, OrderCalcMargin, TRADE_RETCODE, OnTradeTransaction docs | content in section 6-7 is [KNOWLEDGE] only |
| Academic papers | not retrieved; citations from memory |
