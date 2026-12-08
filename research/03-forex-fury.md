# 03 - Forex Fury: publicly described concept, evidence quality, and an original low-volatility session scalper

Retrieved 2026-11-01. Public sources only. No decompiling, no cracked/leaked files, no paywalled scraping. Nothing below is the vendor's algorithm unless tagged [VENDOR] with a source; everything tagged [INFERRED] is our reasoning, not a vendor rule.

## Summary

- Forex Fury (Rypax Inc., sold at forexfury.com) is a commercial MT4/MT5 EA marketed as a "range based trading method that works best in low volatility", run about one hour per day, one pair per account, 0-7 trades/day [VENDOR S1].
- Documented windows (FAQ): 20:00-20:59 UTC/GMT (late-US/pre-Asian lull), and a second window starting ~07:02 GMT (Frankfurt open) [VENDOR S2]. Broker GMT offset is handled by the user manually.
- Publicly named settings: MaxSpread (FAQ example: raise above 2.5 if the broker spread is wider; About page: default 5 points), Only Range Trading, One Set Trade Per Day, Max Orders (set 1 for FIFO brokers), UseIncreamentalLotSize, trailing stop, Dynamic Retrace, Martingale [VENDOR S2, S3]. Exact semantics and defaults are not public.
- Versions seen: V4, V6, "Core/CORE 2026", plus account-labelled variants (200%, 500% AGGRESSIVE). No release dates are given [S1, S3].
- Independent evidence is thin. Myfxbook pages returned HTTP 403 and archive.org was blocked, so no verified gain/DD/trade-count was obtained. Third-party reviews seen were affiliate-style or VPS-vendor content [S4].
- A third-party review claims default settings run without a stop-loss and that there is no news filter [S4, one source, unconfirmed against vendor]. Treat as a risk flag, not a fact.
- Cost arithmetic: a 5-pip TP / 30-pip SL scalper with 1.5 pip round-trip cost needs a 90.0% win rate to break even (85.7% before costs). Small cost moves swing it by several WR points, which is why spread/liquidity filters are the core of any such design.
- Section 7 gives an ORIGINAL design (OUR HYPOTHESIS) with explicit cost-block gates. It is not a reconstruction of Forex Fury.

## Versions

| Version / label | Evidence | Date | Source | Type |
|---|---|---|---|---|
| "Founded 2014", "10+ years" | marketing text; footer copyright reads 2021 (inconsistent) | none | S1, S3 | vendor-reported |
| V4 (introduced "Dynamic Retrace") | settings text | none | S3 | vendor-reported |
| V6 ("The Best BOT Gets BETTER" post) | post title | none | S3 | vendor-reported |
| CORE / Core26 / "2026 CORE UPDATE" | site headline, monthly "SET files" | 2026 (no day) | S1, S3 | vendor-reported |
| Account variants: GBPUSD Low ("7 Years"), USDCAD 50K, EURUSD (NEW), EU RANGE, 200%, 500% AGGRESSIVE, member REAL/CORE | Myfxbook links on site | none | S1 | vendor-reported (unverified by us) |

No changelog, no per-version mechanism differences were found.

## Publicly described mechanism, step by step

1. Premise: trade only in low-volatility conditions using a range-based method [VENDOR S1]. The About page says an "Only Range Trading" filter restricts trades to ranging conditions and lowers trade count [VENDOR S3].
2. Session: one window per account. Window 1 = 20:00-20:59 UTC/GMT; Window 2 = Frankfurt open, starting 2 minutes after 07:00 GMT (07:02-07:59 at GMT 0). Times are shifted by the broker's GMT offset, which the user computes by comparing Market Watch time to GMT [VENDOR S2]. About page: "typically late US session (about 4-5 PM EST)" [VENDOR S3]. Note: 4-5 PM EST is 21:00-22:00 UTC in winter and 20:00-21:00 UTC in US daylight time, so the vendor's own description is DST-dependent [INFERRED]. Whether the EA corrects for US/EU DST is not stated (unknown).
3. Frequency: "0-7 trades per day", one pair per account [VENDOR S1]. "One Set Trade Per Day" caps a day to one set of trades [VENDOR S3]. Max Orders = 1 on FIFO brokers [VENDOR S2].
4. Range detection: not documented. How "range" is measured (lookback, indicator, bar timeframe) is unknown. A testimonial says set files are "based around 1hr time frames with added functions" [S1, testimonial, weak].
5. Entry confirmation: not documented publicly. Do not assume.
6. Spread filter: MaxSpread; trades do not open if spread exceeds it. FAQ calls a too-low MaxSpread the most common reason it doesn't trade; if broker spread >2.5, raise it. About page default 5 points [VENDOR S2, S3]. Units (pips vs points) are inconsistent between the two pages (unknown).
7. Slippage filter: not mentioned (unknown).
8. TP/SL: set files exist at Low/Medium/High risk [VENDOR S1]. Trades close on TP, SL or other exit logic, not on time [VENDOR S3]. Trailing stop is optional [S3]. FAQ notes indices/commodities need TP/SL adjusting [S2]. A third-party review says default settings run without a stop-loss [S4; single source, unconfirmed]. Actual TP/SL distances are not public.
9. Position sizing: UseIncreamentalLotSize (balance-scaled lots) can be set FALSE for small accounts [VENDOR S2]. Dynamic Retrace and Martingale exist as options; the vendor says neither is used on its own accounts "yet" [VENDOR S3]. Other 'aggressive' labels (200%, 500%) imply higher-risk configs; parameters not given [S1].
10. News: FAQ does not address; reviewer says no built-in news filter [S4, unconfirmed].
11. Pairs: majors GBPUSD, USDJPY, USDCHF, AUDUSD, EURUSD; indices/gold broker-dependent [VENDOR S2]. Account link names also show USDCAD [S1].
12. Platform: MT4/MT5, PC/VPS; FIFO/ECN compatible claim [VENDOR S1].

## Why low-vol scalping works under favourable execution, and when it breaks

[INFERRED / arithmetic, ours]

Setup: win gains TP, loss costs SL, round-trip cost c (spread + commission + average slippage), all in pips, treated symmetrically (c is paid on every trade, wins and losses alike). Net per win = TP - c; net per loss = SL + c.

    EV = p(TP - c) - (1 - p)(SL + c) = p(TP + SL) - (SL + c)
    EV = 0  =>  breakeven WR  p* = (SL + c) / (TP + SL)

Derivation check: p*TP - p*c - SL - c + p*SL + p*c = p(TP+SL) - SL - c. Correct (the p*c terms cancel).

Examples, TP 5 / SL 30:

| c (pips) | p* | Note |
|---|---|---|
| 0 | 30/35 = 85.7% | frictionless |
| 1.0 | 31/35 = 88.6% | tight ECN |
| 1.5 | 31.5/35 = 90.0% | the brief's case |
| 3.0 | 33/35 = 94.3% | widened spread near rollover |
| 5.0 | 35/35 = 100% | no edge possible |

dp*/dc = 1/(TP+SL) = 2.86 WR points per pip of cost. So +1.5 pip spread widening costs ~4.3 WR points, large against a claimed ~90%+ WR regime. Cost/TP ratio c/TP = 30% at c=1.5; at c=3 it is 60%.

Symmetric-cost caveat: in reality spread hits entry and stop fills differently (a long's SL fills at bid; its TP triggers at bid too, so the spread is paid once at entry; slippage on stop fills is asymmetric and adverse). Use the formula as a screening bound, then replace c with measured per-outcome costs from tick data.

Mechanics of the failure modes [INFERRED]:
- High-WR / small-TP / large-SL payoff is negatively skewed: many small wins, rare large losses. WR claims near p* are fragile; a handful of SL hits erase weeks of TP.
- Rollover (~21:00-23:00 UTC; broker-specific, shifts with US DST) thins liquidity and widens spreads, sometimes several-fold on retail feeds. The vendor's own 20:00-20:59 UTC window sits immediately before that period; the spread filter is therefore load-bearing, not cosmetic. A 1-hour window at the edge of rollover is a design with high sensitivity to broker spread behaviour and to DST handling.
- Volatility expansion (news, session open) makes ranges break; the SL tail dominates. A range-only filter helps only if its detector is not itself lagging.
- Execution: tester/backtest with fixed or minute-level spread overstates edge for this style (see doc 06).

## Public performance evidence and its quality

- Vendor lists 8 Myfxbook accounts, described as "verified by a third party" [S1]. Our fetch of Myfxbook returned HTTP 403 and archive.org was blocked in this environment, so we did NOT see gain, drawdown, trade count, account age, or "track record verified"/"trading privileges verified" flags. Do not quote any figure.
- Vendor claims: "26K+ users", "7 years" GBPUSD Low account label, "no fixed monthly return", disclaimer that past performance is no guide [S1].
- Testimonial claim "no drawdown above 4%" is unverified [S1].
- Third-party text says some Forex Fury Myfxbook accounts were deleted over time and that a "93% win rate" is a vendor figure [S4]; the 93% appears in search snippets only, not on pages we fetched. Treat both as unconfirmed.
- Referral links to recommended brokers on the site suggest affiliate incentives [S1; fetch tool observation].
- ForexPeaceArmy page returned 403; Trustpilot appears in search results with mixed/negative entries but pages were not read [S5].
- Overall quality: LOW. Vendor-controlled accounts; no independent audit seen; broker-selected spread/execution matter for this style. Myfxbook "verified" only proves data comes from the broker feed, not that the account is not selectively published (survivorship via deleted accounts).

## Unknowns

- Range definition, indicators, bar timeframe, entry trigger and direction logic.
- Exact TP/SL distances and stop-loss defaults per set file; whether a stop exists by default.
- DST handling and whether windows are server-time or GMT-computed.
- Slippage/requote handling; spread units; spread-averaging vs instantaneous.
- News handling.
- Measured performance from any verified source.
- Which version introduced which feature.

## Original scalper design (OUR HYPOTHESIS)

Not derived from Forex Fury internals. Goal: a low-volatility session scalper whose first rule is "do not trade when costs overwhelm expected return". All thresholds are starting points to be tested, not claims.

Definitions (computed on the account's own broker feed, in price units/pips):
- c_now = current spread + commission (pips) + slip_allow (rolling mean slippage of our last N fills, floor 0.2).
- spread_med = rolling median spread over last 5 trading days in the same minute-of-day bucket.
- ATR_m = ATR(14) on M5; RangeW = high-low over last K M5 bars (K=12, i.e., 1 hour).
- TP, SL in pips, fixed per instrument by test, with SL chosen first (structural) and TP second.

Gates, ALL must pass to arm an entry; any failure = no trade and log reason code:
1. Cost/TP gate: c_now / TP <= 0.20 (stricter than the 30% in the 1.5-pip example).
2. Breakeven margin gate: required p* (formula above, using c_now) <= p_est - m, where p_est is the lower 80% bound of the walk-forward-estimated WR for this config and m = 3 points. If no estimate, do not trade.
3. Spread cap relative to median: spread <= min(1.3 x spread_med, abs_cap).
4. ATR band: ATR_pctile(ATR_m, 60-day) in [10th, 60th] percentile - blocks both dead and expanding markets.
5. Range compression: RangeW <= 1.5 x ATR_m x sqrt(12) equivalent, or RangeW below a percentile threshold; plus no breakout close beyond range in the last 3 bars.
6. Rollover exclusion: block from (broker rollover time - 30 min) to (+60 min), where the rollover time is derived from observed spread spikes on our feed, DST-aware (UTC-based schedule with explicit US/EU DST table), not a hardcoded server hour.
7. Session whitelist: a configured UTC window (e.g., low-vol windows tested in walk-forward), never "server hour".
8. News exclusion: block +/-30 min around high-impact scheduled events for the instrument's currencies (calendar file, or MT5 calendar API where available); fail closed if calendar is unavailable.
9. Daily trade cap (e.g., 3) and a daily loss cap (e.g., 1 x SL-equivalent risk budget); max 1 open position per symbol-magic.
10. Slippage gate: if the last 3 fills' slippage > 0.5 x TP/10, pause 24h and alert.
11. No martingale, no grid, no recovery sizing. Fixed fractional risk.
12. Hard SL always attached at order time.

Validation plan: (a) real-tick tester runs only (see doc 06), refusing any run where the journal reports generated ticks for the window; (b) per-trade cost attribution comparing tester vs live demo; (c) pre-registered thresholds, walk-forward, deflated Sharpe over all variants tried; (d) live demo reconciliation of c_now distribution vs tester.

## Claim register

| # | Claim/feature | Source URL | Retrieved (2026-11-01) | Product version | Type | Confidence | Unknown | How to test |
|---|---|---|---|---|---|---|---|---|
| 1 | Range-based method for low volatility | https://www.forexfury.com/ | yes (WebFetch, summarised) | Core/V6 era | vendor-reported | M (that vendor says it) / L (that it is true) | range definition | Reconstruct own detector; test on real ticks |
| 2 | ~1 hour/day, 1 pair/account, 0-7 trades/day | https://www.forexfury.com/ | yes | Core | vendor-reported | M | inconsistency with "24/7" | Count trades/day on a live demo copy (if licensed) or in our own design |
| 3 | Window 1 20:00-20:59 UTC; Window 2 07:02-07:59 GMT; broker offset applied manually | https://www.forexfury.com/faq/ | yes | not stated | vendor-reported | M | DST handling | Check spread/vol profile in those windows on our feed |
| 4 | MaxSpread: raise if spread >2.5; default 5 points | /faq/ and /about-us/ | yes | not stated | vendor-reported | L (units conflict) | units, default per version | Measure spread distribution in window per broker |
| 5 | Options: Only Range Trading, One Set Trade Per Day, trailing, Dynamic Retrace, Martingale (not used on vendor accounts "yet") | https://www.forexfury.com/about-us/ | yes | V4+ | vendor-reported | M | semantics | Not reproducible without vendor docs; do not copy |
| 6 | Presets Low/Medium/High; 200%/500% variants | https://www.forexfury.com/ | yes | Core | vendor-reported | M | parameters | n/a |
| 7 | Myfxbook accounts "verified by a third party" | https://www.forexfury.com/ (links listed there) | page yes; Myfxbook 403 | various | vendor-reported; not independently observed | L | all stats | Open links in a normal browser; record gain/DD/trades/age/verification flags and deletion history |
| 8 | Default settings run without stop-loss; no news filter | https://newyorkcityservers.com/blog/forex-fury-review | yes | unspecified | third-party (VPS vendor, commercial interest) | L | unconfirmed vs vendor | Verify via vendor guide or demo |
| 9 | Some Myfxbook accounts deleted; "93% win rate" is vendor figure | search snippets (S4, S5) | snippet only | unspecified | third-party, unverified | L | which accounts | Check archive snapshots of Myfxbook list |
| 10 | Breakeven WR p* = (SL+c)/(TP+SL); 90.0% for 5/30/1.5 | derived here | n/a | n/a | inferred (arithmetic) | H (arithmetic) | real c asymmetry | Replace c with tick-measured costs |
| 11 | Rollover (~21-23 UTC) widens spreads | general market knowledge, not fetched | n/a | n/a | inferred | M | broker-specific | Measure spread by minute-of-day in our tick data |

Source list: S1 https://www.forexfury.com/ ; S2 https://www.forexfury.com/faq/ ; S3 https://www.forexfury.com/about-us/ ; S4 https://newyorkcityservers.com/blog/forex-fury-review (plus search-engine snippets from other affiliate-style reviews); S5 https://www.forexpeacearmy.com/forex-reviews/12226 and Trustpilot (listed in search, not read).

## Access log

| Target | Result |
|---|---|
| forexfury.com home, /faq/, /about-us/ | fetched OK (content summarised by fetch tool's small model; exact wording not verified against raw HTML) |
| Vendor user guide / success guide / settings pages | not located; search did not surface them; "Forex Fury Success Guide" is referenced in FAQ, members area |
| Myfxbook forex-fury-live-gbpusd-low/2509034 | HTTP 403; other 7 Myfxbook accounts NOT attempted individually (same host) |
| web.archive.org | fetch blocked by tool ("unable to fetch") |
| ForexPeaceArmy review 12226 | HTTP 403 |
| newyorkcityservers.com review | fetched OK (commercial VPS vendor) |
| Benzinga, whop, coinspot, Trustpilot, gumroad resellers | seen in search results only; not read |
| ForexFactory, FXBlue, YouTube | not searched (time-boxed) |
