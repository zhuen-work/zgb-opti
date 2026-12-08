# Quantum Queen and Quantum Queen X — public-source research

Retrieved 2026-11-01. mql5.com was NOT directly fetchable (connection refused) and web.archive.org was blocked by the tool; the MQL5 pages were therefore known only through search-engine summaries and third-party pages. All vendor and reviewer figures are UNVERIFIED.

## 1. Summary
- Both are closed-source, XAUUSD-only, MT5, hedging-account EAs by Bogdan Ion Puscasu / Incredible Traders (Romania). The developer name is confirmed by several independent-ish sources [3][4][5]; "Quantum Trading Systems" was not confirmed.
- Original Quantum Queen: described as a "trend-following grid" with six sub-strategies (reviewer wording), reportedly delisted around July 2026; Quantum Queen X (published 2026-07-14, v4.3 as of 2026-07-22) is its successor on the "same core engine", default preset 9 strategies. [3][4]
- Grid/averaging is the central mechanism. Lot sizing, spacing, basket exits are NOT publicly specified. The v2.0 (May 2025) changelog claim "martingale removed" comes from a VPS-vendor review, not verified. [3]
- The only public performance numbers (+214% live, ~12% monthly, DD <22%, 87.85% backtest win rate, $10k to $21M) are vendor figures relayed by a commercial VPS reseller; no signal URL was shown. [3]
- A single user blog reports a live IC Markets deep buy grid that his external protection tool closed at 30% drawdown. One anecdote, unverified. [6]
- For Queen X: no live record exists; the reviewer says none provided. [4]
- Bottom line: a grid system whose risk is hidden in locked parameters; the win-rate is not informative about tail risk (see section 8).

## 2. Versions identified
| Version | Date | Change | Source |
|---|---|---|---|
| Quantum Queen (product 118805) | listed by 2025-11 | original; ~$1,299; 6 strategies per reviewer; rating 4.98 (400+) per reviewer | [3] |
| QQ v2.0 | May 2025 | "removed martingale from all strategies"; closed system (internal settings locked) | [3] vendor-reported via reviewer |
| QQ discontinuation | ~July 2026 | reported "removed from sale"/relisted as QQ X; also an "OmniGold" limited release mentioned | [4][7] third-party |
| Quantum Queen X (product 185687) | published 2026-07-14 | successor, same core engine, Custom Mode, default preset 7 -> 9 strategies (listing also says "12 optimized built-in" — unreconciled) | [4][5] |
| QQ X v4.3 | 2026-07-22 | current at review date; no later version checked | [4] |
The /updates page (118805/updates) was NOT accessed, so the real changelog is unknown.

## 3. Publicly described mechanism
1. [VENDOR] XAUUSD chart only; MT5 only; hedging account required; 2-decimal gold quotes (3-decimal brokers incompatible) [4][5].
2. [VENDOR] Multi-strategy "trend-following" engine; picks strategies by volatility and trend strength [3 reviewer, relaying vendor].
3. [VENDOR] Builds positions as a grid (waits for directional bias, then adds) [3][4].
4. [VENDOR via reviewer] v2.0 removed martingale; [INDEPENDENT-ish] QQ X review says evidence does not establish classic martingale doubling, risk depends on entry count, level distance, exit logic, margin [4]. Whether lots increase per level is UNKNOWN.
5. [VENDOR] User chooses risk level / preset; four set files (VT Markets/IC RAW medium, low risk; Roboforex ECN; Fusion Zero) [4]. Internal parameters locked [3].
6. [VENDOR] Requirements: leverage 1:100 min, 1:500 recommended; $500 min deposit, ~$1,000 recommended at 1:500; ECN/RAW; VPS mandatory [3][4][5].
7. [INDEPENDENT, single user] With recommended settings the EA opened a deep buy grid in an XAUUSD event on IC Markets RAW; closed externally at 30% DD; his 2-year backtest with 300 ms delay hit 30% DD many times [6].
8. [INFERRED] The recommended $1,000 on 1:500 for a grid on gold implies very small base lots (e.g. around 0.01 per $1k) — inference only.
9. Price-action filters, regime detection, basket TP/SL, spacing, max concurrent exposure, behaviour in strong trends: NOT PUBLICLY DOCUMENTED in anything I could read.

## 4. Strengths / plausible conditions (INFERENCE)
- Gold trending with shallow pullbacks and mean-reverting noise inside the trend: adding on dips and taking basket profit works.
- Multiple strategy modules might diversify entry timing.
- Small base lot relative to equity keeps small drawdowns tolerable.

## 5. Weaknesses / failure scenarios (INFERENCE unless stated)
- Strong one-directional moves against the grid (gold 2026: spot fell 9.5% on 2026-01-30 from 5,594.82 to 4,883.62, steepest since 1983 per Reuters/LSEG as reported [8]; further intraday 6.3% drop in March 2026 [8]). A $700 daily move is a grid-killer unless exposure is capped.
- Gaps/slippage past SL; spread widening at rollover; broker-specific (3-decimal incompatibility signals fragility to broker feed).
- Floating loss hides inside the equity curve; balance-based reporting looks smooth.
- Closed system: user cannot check max exposure; Custom Mode combos untested by vendor [4].
- Single user report of 30% DD from a spike [6].

## 6. Public performance evidence and its quality
| Item | Value | Type | Quality |
|---|---|---|---|
| QQ live (Myfxbook) | +214% over 20+ months, ~12% monthly avg, DD "below 22%" | vendor claim via a VPS reseller [3] | no signal URL seen; unverifiable; 12% monthly compounding is implausible to sustain without tail risk (inference) |
| QQ backtest 2018-2024 | 87.85% win rate, 18.64% maxDD, $10k to $21M | vendor [3] | backtest, reviewer notes no slippage/spread variation; absurd growth = grid compounding artefact (inference) |
| QQ rating | 4.98/5, 400+ reviews | MQL5 via [3] | marketplace reviews are purchase-gated but unaudited |
| QQ X | no live record; 7 reviews (5.0), 42 comments at 2026-07-22 | [4] | none |
| Negative | 30% DD live event | single blog [6] | anecdote |
Signal/Myfxbook pages: NOT located (search returned none). Reviewers (NYCServers) sell VPS hosting; affiliate relationship undisclosed on page [3][4] — treat as promotional.

## 7. What remains unknown
Grid spacing; lot per level and growth rule; max levels; basket TP/SL; any hard equity stop; what "6/7/9/12 strategies" are; regime detection details; real live record (age, DD, deposit load); behaviour in Jan-2026 and Mar-2026 crashes on a live signal; whether QQ X v4.3 changed risk; MQL5 comment/review contents; update changelog.

## 8. Quantitative analysis — HYPOTHETICAL generic grid (NOT Quantum Queen's parameters)

### 8.1 Assumptions
XAUUSD 100 oz per 1.00 lot ($1 move = $100/lot); min lot 0.01. Buy grid, first entry at price P0, then a further buy every S dollars lower, N=10 levels total, level k lot = round(0.01 * m^k, 2), min 0.01. No SL, no basket exit before the adverse move D (measured from first entry). Leverage 1:500, spot ~ $4,000 (consistent with ~4,100-4,900 range in 2026 [8]) -> margin $800/lot, stop-out when equity <= 50% of used margin. Margin held constant (simplification). Computed with a small script (python, step 0.5). Cells below: levels filled / total lots / average entry distance below P0 / floating loss.

Gold context [8]: -9.5% in a day on 2026-01-30 (~$710 on ~$5,595); -6.3% intraday in March 2026; 7 futures days of -3.5% or more in 2026 by early Oct. So $100-$150 moves are well within ordinary 2026 days; I found no source counting $200 days (my arithmetic: $200 is ~4-5% at $4-5k).

### 8.2 Results (N=10, 0.01 start)
Format: filled / lots / avg entry dist / floating loss.  MC = adverse move from first entry to margin call.

S=$3
| Multiplier | $20 | $50 | $100 | $150 | Max lots | MC $1k | MC $10k |
|---|---|---|---|---|---|---|---|
| 1.0 | 7/0.07/9.0/-$77 | 10/0.10/13.5/-$365 | 10/0.10/-$865 | 10/0.10/-$1,365 | 0.10 | $109.5 | $1,009.5 |
| 1.3 | 7/0.18/12.2/-$141 | 10/0.43/19.4/-$1,316 | -$3,466 | -$5,616 | 0.43 | $39.0 | $248.0 |
| 1.5 | 7/0.31/13.5/-$200 | 10/1.12/21.7/-$3,173 | -$8,773 | -$14,373 | 1.12 | $27.0 | $107.0 |
| 2.0 | 7/1.27/15.2/-$614 | 10/10.23/24.0/-$26,568 | -$77,718 | -$128,868 | 10.23 | $19.5 | $30.0 |

S=$5
| Multiplier | $20 | $50 | $100 | $150 | Max lots | MC $1k | MC $10k |
|---|---|---|---|---|---|---|---|
| 1.0 | 5/0.05/10.0/-$50 | 10/0.10/22.5/-$275 | -$775 | -$1,275 | 0.10 | $118.5 | $1,018.5 |
| 1.3 | 5/0.09/12.8/-$65 | 10/0.43/32.3/-$760 | -$2,910 | -$5,060 | 0.43 | $52.0 | $261.0 |
| 1.5 | 5/0.12/14.2/-$70 | 10/1.12/36.1/-$1,555 | -$7,155 | -$12,755 | 1.12 | $41.5 | $121.5 |
| 2.0 | 5/0.31/15.8/-$130 | 10/10.23/40.0/-$10,180 | -$61,330 | -$112,480 | 10.23 | $30.0 | $46.0 |

S=$10
| Multiplier | $20 | $50 | $100 | $150 | Max lots | MC $1k | MC $10k |
|---|---|---|---|---|---|---|---|
| 1.0 | 3/0.03/10.0/-$30 | 6/0.06/25.0/-$150 | 10/0.10/45.0/-$550 | -$1,050 | 0.10 | $141.0 | $1,041.0 |
| 1.3 | 3/0.04/12.5/-$30 | 6/0.13/33.1/-$220 | 10/0.43/64.7/-$1,520 | -$3,670 | 0.43 | $83.5 | $293.5 |
| 1.5 | 3/0.04/12.5/-$30 | 6/0.20/37.0/-$260 | 10/1.12/72.2/-$3,110 | -$8,710 | 1.12 | $71.0 | $158.0 |
| 2.0 | 3/0.07/14.3/-$40 | 6/0.63/41.0/-$570 | 10/10.23/80.1/-$20,360 | -$71,510 | 10.23 | $53.0 | $86.0 |

Reading: (a) with fixed 0.01 lots and 10 levels the grid survives a $100+ move on $1k only until about $110-140, i.e. it is the account size, not the grid, that bounds loss; (b) any multiplier >= 1.3 compresses the margin-call distance to tens of dollars on a $1k account and ~$250 on $10k, and 2.0 produces losses far exceeding any account ($128k at 0.01 base). Ten levels at 1.0 is also the cap; real grids with more levels would continue to accumulate loss linearly beyond N. Where the 20/50/100/150 rows show losses greater than the account, the account would already be stopped out; those cells are exposure, not realised loss. Note "fixed lot" total exposure is tiny (0.10 lot) — hence a realistic fixed-lot product on $1k is far less dangerous than a multiplier one; which one QQ is, is UNKNOWN. Lots rounding to 0.01 means 1.3 is effectively 0.01,0.01,0.02,0.02,0.03,... .

### 8.3 Win-rate illusion
Let p = probability a basket closes in profit by W, otherwise a loss L (stop-out or forced close). Expectancy per basket E = p*W - (1-p)*L. Break-even p* = L/(W+L). Example: W = $15 (a small basket TP), L = $1,500 (a 10x-cycle disaster): p* = 99.0%; a system that wins 98% of baskets still has E = 0.98*15 - 0.02*1500 = -$15.3. With W = $20, L = $500: p* = 96.2%; p = 95% -> E = -$6. An 87.85% win rate (vendor backtest) with a loss tail ~7x the average win would be break-even; the headline win rate says nothing without the loss tail. The tail is rare, so a short live record (months) can show 100% wins; the sample needed to observe a 1-in-50 event with 95% confidence is ~150 baskets, and a 1-in-500 event ~1,500. Hence survivorship in early live signals is expected even for negative-expectancy grids (inference/math).

## 9. Original design ideas (OUR HYPOTHESIS)
A. Trend/pullback module WITHOUT unlimited grid or martingale:
- Trend state from a higher timeframe (e.g. H4 TSMOM/EMA slope), entries on pullback to a volatility-normalised level (e.g. retrace of 0.5-1.0 ATR) in trend direction; single position, fixed fractional risk with a hard SL; optional one scale-in only after the first position is at breakeven (pyramiding winners, never averaging losers).
- Exit: ATR trail or R multiple; regime-off (no entries) when ADX/vol percentile outside a band; pre-register everything; test in MT5 tester real ticks.
B. Separate experiment only: bounded grid.
- Max 4 levels, constant lots (no multiplier), spacing >= 1 ATR(D1)/6, hard equity stop at e.g. 3% account, hard cap on aggregate lots and on margin (<20%), basket SL always present. Worst case is computable ahead of time: loss = sum(lot_k*100*(D_stop - kS)); require worst case <= risk budget by construction. Evaluate with a null (random-entry same-grid) and including Jan-30-2026-style gap scenarios with slippage; report max floating DD, not balance DD.
Both labelled hypotheses; no claim of edge.

## 10. Claim register
| # | Claim/feature | Source URL | Retrieved | Product version | Type | Conf | Unknown | How to test |
|---|---|---|---|---|---|---|---|---|
| 1 | Developer Bogdan Ion Puscasu / Incredible Traders | newyorkcityservers.com/blog/quantum-queen-x-review ; mql5.com/en/blogs/post/772412 (via search) | 2026-11-01 | QQ, QQ X | independently observed (multiple third parties) | M-H | "Quantum Trading Systems" not verified | open MQL5 seller page |
| 2 | Trend-following grid w/ multi strategies | https://newyorkcityservers.com/blog/quantum-queen-ea-review | 2026-11-01 | QQ | vendor-reported (relayed) | M | strategy list | inspect listing text |
| 3 | v2.0 (May 2025) removed martingale | same | 2026-11-01 | QQ v2.0 | vendor-reported (relayed) | L-M | lot rules | check /updates changelog; run on demo & log lots |
| 4 | +214% live, 12%/mo, DD<22%, 87.85% WR | same | 2026-11-01 | QQ | vendor-reported | L | no signal link | find Myfxbook, check deal-level & DD |
| 5 | Hedging account, 2-dec gold, 1:100-1:500, $500 min | https://newyorkcityservers.com/blog/quantum-queen-x-review ; MQL5 ko listing (search summary) | 2026-11-01 | QQ X | vendor-reported | H (consistent across sources) | exposure/margin use | n/a |
| 6 | QQ X published 2026-07-14, v4.3 on 07-22, price $1,099.99 | quantum-queen-x-review | 2026-11-01 | QQ X v4.3 | independently observed (reviewer) | M | current version | re-fetch MQL5 |
| 7 | QQ X no public live record | same | 2026-11-01 | QQ X | independently observed (reviewer) | M | any newer signal | search signals page |
| 8 | Live 30% DD closed externally on IC RAW XAUUSD | https://www.mql5.com/en/blogs/post/772412 (search summary only) | 2026-11-01 | QQ (version unknown) | independently observed (single user, unverified) | L-M | date, settings, version | read full post, reproduce with tester |
| 9 | QQ delisted/succeeded by QQ X | review pages; mql5 blog 772308/772726 (search summaries) | 2026-11-01 | QQ/QQ X | third-party | M | reason | read posts |
| 10 | Grid spacing/lot/basket rules | none | 2026-11-01 | all | not public | n/a | all | cannot test w/o source; observe on demo |
| 11 | Gold 2026 single-day -9.5% (2026-01-30) | https://gvwire.com/2026/01/30/gold-set-for-steepest-daily-drop-since-1983-silver-eyes-worst-day-ever/ | 2026-11-01 | n/a | independently observed (news, via search summary) | M-H | exact $ range | check broker M1 data |

## 11. Access log
- mql5.com/en/market/product/118805, /185687, mql5.com/8cq9h, mql5.com/ko/market/product/185687, mql5.com/en/blogs/post/772412 — FAILED (ECONNREFUSED, direct fetch).
- /118805/updates, /comments, /reviews — NOT accessed (fetch refused; never retried via alternatives).
- web.archive.org — FAILED (tool disallowed).
- newyorkcityservers.com/blog/quantum-queen-ea-review (updated 2026-10-07) — SUCCESS; quantum-queen-x-review (dated 2026-07-22) — SUCCESS (both a VPS reseller, promotional).
- Web searches (QQ grid/developer; QQ X; reviews on FPA/FF/Myfxbook; Atropos blog; gold volatility) — SUCCESS as search summaries only; the MQL5 blog and listings are known only via those summaries. No Myfxbook, MQL5 Signals, ForexFactory or FPA page for QQ found.
- Listing text for QQ X (Korean) was only available as search-engine paraphrase.

Sources: [3] newyorkcityservers.com/blog/quantum-queen-ea-review; [4] newyorkcityservers.com/blog/quantum-queen-x-review; [5] mql5.com/ko/market/product/185687 (search summary); [6] mql5.com/en/blogs/post/772412 (search summary); [7] mql5.com/en/blogs/post/772308, 772726 (search summaries); [8] news via search: gvwire.com 2026-01-30, thepeninsulaqatar.com 2026-01-31, xtb.com 2026-03-23, morningstar Data Talk.
