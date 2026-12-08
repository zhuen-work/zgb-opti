# Goldie Razor (pro-scalper.com) — public-source research

Retrieved 2026-11-01. Everything below is from ONE vendor page plus a failed search for independent evidence. Treat all of it as vendor marketing (UNVERIFIED).

## 1. Summary
- Goldie Razor is sold from pro-scalper.com as an XAUUSD M15 range-breakout EA with an H4 EMA(50) trend filter, a "6-level yellow ladder" trailing stop, and "failed-breakout recovery". [VENDOR][1]
- It is sold as part of a bundle ("One Purchase — All EAs", four EAs). No price was visible. [VENDOR][1]
- The vendor page gives NO backtest, NO live results, NO win rate, NO changelog and NO dates. [1]
- Searches found NO independent review, NO MQL5 Market listing, and NO Myfxbook/MQL5 Signals record for it. [2]
- Several rules we care about (sessions, max trades, lot sizing, SL/TP distances, range size limits) are not stated at all.
- The "recovery" is described as closing the loser and opening an opposite trade (a reversal), which is not on its face a grid or martingale; but lot sizing of the recovery is unknown, so martingale cannot be excluded or confirmed.
- Net: usable only as a source of generic ideas. Nothing here is evidence of an edge.

## 2. Versions identified
| Version | Date | Change | Source |
|---|---|---|---|
| V2.8.5 | unknown (page marked "New"/"Featured") | main listing | [1] |
| V2.8.4 | unknown | Settings Visualizer labelled V2.8.4; listed under "Also available" | [1] |
| V2.8.6, V2.8.8 | unknown | listed under "Also available"; no description | [1] |
| Goldie Razor V2 (classic) | unknown | H1 timeframe variant | [1] |
Caveat: the page's labelling is internally inconsistent (visualizer = V2.8.4, listing = V2.8.5; V2.8.8 listed as available). No changelog, so which behaviour belongs to which version is UNKNOWN. Footer shows only "© 2026".

## 3. Publicly described mechanism (all from [1]; fetched through a summarising tool, so wording is paraphrased)
1. [VENDOR][1] Timeframe M15, symbol XAUUSD.
2. [VENDOR][1] Range: "M15 Range + Quality Filter" with a configurable lookback and min/max range-size filters (numbers not given). Simulator draws Range High / Range Low.
3. [VENDOR][1] Trend filter: H4 EMA 50. Price above -> BUY only; below -> SELL only.
4. [VENDOR][1] Entry: pending BUY STOP above Range High and SELL STOP below Range Low (offset size not given).
5. [VENDOR][1] Pre-fill reversal: if price touches the zone, the stop never fills and price reverses, the EA opens a counter trade.
6. [VENDOR][1] Failed-breakout recovery: if a breakout fills then reverses at the range edge, the EA closes the loser and opens a recovery trade in the opposite direction.
7. [VENDOR][1] Cooldown: after a reversal/recovery closes, that side is blocked for a period (length not given).
8. [VENDOR][1] Trailing: six equally spaced "yellow" reference lines; each touch moves SL one level behind price; simulator shows SL to Edge Top, then Yellow 6, then Yellow 5.
9. [VENDOR][1] Page says "automatic breakeven on all EAs"; no Razor-specific rule.
10. [INFERRED] Whether recovery lots are larger than the original (martingale-like) is unknown; do not assume either way.
Not stated anywhere: sessions, max simultaneous trades, lot sizing, SL/TP distances, spread/slippage limits, news handling.

## 4. Strengths / conditions where it plausibly works (INFERENCE)
- Gold sessions with clean range-then-expansion (e.g. consolidation followed by directional move) where an EMA filter agrees with the break.
- Trailing ladder can capture extended trends once SL is moved to profit.
- Pre-defined pending orders avoid chasing; the trend filter reduces counter-trend breaks.

## 5. Weaknesses / failure scenarios (INFERENCE unless stated)
- False breakouts and chop: the product itself feels it needs failed-breakout detection and recovery, which implies this is the dominant loss mode [VENDOR-implied][1].
- Reversal-on-reversal whipsaw: recovery trade can itself be stopped in a V-shaped market; cooldown mitigates but cost is unknown.
- H4 EMA is slow: after a trend turn, filter blocks the right-direction trade for hours/days.
- Spread spikes/slippage on stop orders at news or rollover; gold gaps through pending levels.
- Backtests of pending-order breakouts are very sensitive to tick-model and fill assumptions (compare our own repo experience that sim fills for breakout stops can be unrealizable — apply the same suspicion).
- Closed source: parameters cannot be audited.

## 6. Public performance evidence and its quality
- Vendor page: no figures at all. FAQ disclaims profits. [VENDOR][1]
- Independent: none found (searches [2]). An unrelated "Goldie EA" on Gumroad (onepercentalgo) surfaced; no evidence it is the same product, and it has no rules or results. Not used.
- Live signal / Myfxbook / FXBlue: none found.
- Quality grade: no evidence.

## 7. What remains unknown
Release dates and per-version behaviour; range lookback and size limits; stop offset; SL/TP; session windows; max positions; lot sizing incl. recovery lots; spread filter; any hidden grid/averaging; real results; whether vendor is bundle-selling with unverifiable "lifetime updates". Pricing.

## 8. Original design ideas (OUR HYPOTHESIS — not the vendor's algorithm)
Original range-breakout model, to be tested in our FRESH-style methodology, not copied:
- Define the range from a pre-registered, session-anchored window (e.g. N bars before a chosen session open) rather than a rolling lookback; require range width within a volatility-normalised band (e.g. fraction of daily ATR).
- Direction gate: higher-timeframe slope filter (any of EMA slope, TSMOM sign); test whether it adds anything versus no filter.
- Entry via resting stop beyond range edge + buffer scaled by spread; one attempt per side per day; cancel the opposite order on fill.
- Risk: fixed stop at opposite range edge or ATR multiple, capped fractional risk, max one open position; NO size increase after losses.
- Failed-breakout handling as an exit rule only (close on re-entry into range after N bars); treat a reverse entry as a separately pre-registered, same-size experiment.
- Trailing: test fixed-R ladder vs. simple chandelier vs. no trail; measure on real-tick MT5 tester, not Python-only.
- Pre-register hypotheses, record seeds, compare against a null (random-time same-geometry stops) so edge is not a fill-model artefact.

## 9. Claim register
| # | Claim/feature | Source URL | Retrieved | Product version | Type | Conf | Unknown | How to test |
|---|---|---|---|---|---|---|---|---|
| 1 | M15 range breakout, XAUUSD | https://www.pro-scalper.com/ | 2026-11-01 | V2.8.5 | vendor-reported | M (it is their stated description) | exact range rule | n/a (no source) ; build own and compare behaviour class only |
| 2 | H4 EMA50 direction filter | same | 2026-11-01 | V2.8.5 | vendor-reported | M | period/price type (assumed per page) | A/B filter vs none in own backtest |
| 3 | Buy-stop/sell-stop around range | same | 2026-11-01 | V2.8.4 visualizer | vendor-reported | M | offsets | own tester |
| 4 | 6-level ladder trailing | same | 2026-11-01 | V2.8.5 | vendor-reported | M | spacing in points | compare trail variants |
| 5 | Failed-breakout recovery = close and reverse | same | 2026-11-01 | V2.8.5 | vendor-reported | M | lot size of reverse | test same-size vs bigger |
| 6 | Pre-fill reversal counter trade | same | 2026-11-01 | V2.8.5 | vendor-reported | L-M | trigger definition | pre-registered experiment |
| 7 | Any profitability | none | 2026-11-01 | any | none exists | n/a | everything | would need live signal or own forward test |
| 8 | Recovery is not martingale | none | 2026-11-01 | any | UNKNOWN (not claimed) | L | lot rule | cannot test without source/demo |

## 10. Access log
- https://www.pro-scalper.com/ — SUCCESS (via summarising fetch tool; paraphrased text, no raw HTML/images, screenshots of simulator not seen).
- Web search "Goldie Razor EA pro-scalper XAUUSD breakout review" — success but no relevant independent hits [2]; returned unrelated MQL5 breakout EAs and a Gumroad "Goldie" listing.
- Not tried / not possible: MQL5 comments (product not on MQL5 found), Myfxbook, ForexFactory targeted search, YouTube, archive.org (fetch tool refused web.archive.org).

Sources: [1] https://www.pro-scalper.com/ ; [2] web search results 2026-11-01.
